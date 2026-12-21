// Package ibc observes classic IBC packets on committed Streamer feeds.
// It neither constructs messages nor accesses keys, remote nodes or packet data.
package ibc

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"sync"
	"time"
)

const (
	Send        = "send_packet"
	Receive     = "recv_packet"
	WriteAck    = "write_acknowledgement"
	Acknowledge = "acknowledge_packet"
	Timeout     = "timeout_packet"
	MaxBlocks   = 2048
	MaxEvents   = 512
)

type End struct {
	Chain   string `json:"chain"`
	Channel string `json:"channel"`
	// Port is omitted for historical transfer routes and checkpoints.
	Port string `json:"port,omitempty"`
}

func (e End) PortID() string {
	if e.Port == "" {
		return "transfer"
	}
	return e.Port
}

// Restrict the configuration grammar to transfer and concrete CosmWasm ports.
// The exact address is checked against both on-chain channel ends by the worker.
var contractPort = regexp.MustCompile(`^wasm\.[a-z0-9]{1,32}1[023456789acdefghjklmnpqrstuvwxyz]{38,58}$`)

func (e End) ValidPort() bool {
	return e.PortID() == "transfer" || contractPort.MatchString(e.Port)
}

type Route struct {
	A End `json:"a"`
	B End `json:"b"`
}
type Event struct {
	Kind     string `json:"kind"`
	Src      End    `json:"src"`
	Dst      End    `json:"dst"`
	Sequence string `json:"sequence"`
	Height   int64  `json:"height"`
	Seen     int64  `json:"seen_ms"`
	Ack      string `json:"ack,omitempty"`
}
type Clock struct {
	Height int64 `json:"height"`
	Seen   int64 `json:"seen_ms"`
}
type Snapshot struct {
	Chain    string  `json:"chain_id"`
	Blocks   []Clock `json:"blocks"`
	Events   []Event `json:"events"`
	Gaps     int64   `json:"missing_blocks"`
	Rejected int64   `json:"rejected_blocks"`
	Evicted  int64   `json:"evicted_events"`
}
type Observer struct {
	peers     map[End]End
	mu        sync.RWMutex
	s         Snapshot
	discovery Discovery
}

var chainID = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)
var channelID = regexp.MustCompile(`^channel-(0|[1-9][0-9]{0,19})$`)

// NewUnpaired tracks heights and discovery without producing relay hints.
// Keep New strict so missing routes never silently disable packet processing.
func NewUnpaired(chain string) (*Observer, error) {
	if !chainID.MatchString(chain) {
		return nil, errors.New("invalid unpaired chain ID")
	}
	return &Observer{s: Snapshot{Chain: chain, Blocks: []Clock{}, Events: []Event{}}}, nil
}

func New(chain string, routes []Route) (*Observer, error) {
	if len(routes) == 0 || len(routes) > 64 {
		return nil, errors.New("expected 1 to 64 packet routes")
	}
	peers := map[End]End{}
	seen := map[End]bool{}
	local := false
	for _, r := range routes {
		if r.A.Chain == r.B.Chain {
			return nil, errors.New("identical IBC chains")
		}
		for _, e := range []End{r.A, r.B} {
			// One channel per chain uniquely identifies a route in the journal.
			key := End{Chain: e.Chain, Channel: e.Channel}
			if !chainID.MatchString(e.Chain) || !channelID.MatchString(e.Channel) || !e.ValidPort() || seen[key] {
				return nil, errors.New("invalid or repeated IBC endpoint")
			}
			seen[key] = true
			local = local || e.Chain == chain
		}
		peers[r.A], peers[r.B] = r.B, r.A
	}
	if !local {
		return nil, errors.New("no IBC routes for this chain")
	}
	return &Observer{peers: peers, s: Snapshot{Chain: chain, Blocks: []Clock{}, Events: []Event{}}}, nil
}

type abciEvent struct {
	Type       string
	Attributes []struct{ Key, Value string }
}

func (o *Observer) packet(e abciEvent, c Clock, batch *Discovery) (Event, bool) {
	dest := e.Type == Receive || e.Type == WriteAck
	if !dest && e.Type != Send && e.Type != Acknowledge && e.Type != Timeout {
		return Event{}, false
	}
	v := map[string]string{}
	for _, a := range e.Attributes {
		switch a.Key {
		case "packet_src_port", "packet_dst_port", "packet_src_channel", "packet_dst_channel", "packet_sequence", "packet_ack_hex", "packet_ack":
			if _, ok := v[a.Key]; ok {
				return Event{}, false
			}
			v[a.Key] = a.Value
		}
	}
	seq := v["packet_sequence"]
	n, err := strconv.ParseUint(seq, 10, 64)
	if err != nil || n == 0 || strconv.FormatUint(n, 10) != seq {
		return Event{}, false
	}
	src, dst := v["packet_src_channel"], v["packet_dst_channel"]
	sp, dp := v["packet_src_port"], v["packet_dst_port"]
	if dest {
		src, dst = dst, src
		sp, dp = dp, sp
	}
	local := End{Chain: o.s.Chain, Channel: src, Port: sp}
	remote, ok := o.peers[local]
	if !ok && sp == "transfer" {
		local.Port = ""
		remote, ok = o.peers[local]
	}
	if !ok || sp != local.PortID() || dp != remote.PortID() || remote.Channel != dst {
		batch.add(e.Type, v, c)
		return Event{}, false
	}
	if dest {
		local, remote = remote, local
	}
	out := Event{Kind: e.Type, Src: local, Dst: remote, Sequence: seq, Height: c.Height, Seen: c.Seen}
	if e.Type == WriteAck {
		out.Ack = "unknown"
		if sp != "transfer" || dp != "transfer" {
			// A contract defines its own acknowledgement semantics.
			return out, true
		}
		b := []byte(v["packet_ack"])
		if h := v["packet_ack_hex"]; h != "" {
			b, _ = hex.DecodeString(h)
		}
		var a struct {
			Result []byte
			Error  string
		}
		if json.Unmarshal(b, &a) == nil {
			if a.Error != "" && a.Result == nil {
				out.Ack = "error"
			} else if a.Error == "" && bytes.Equal(a.Result, []byte{1}) {
				out.Ack = "success"
			}
		}
	}
	return out, true
}

func (o *Observer) parse(clock Clock, raw json.RawMessage, batch *Discovery) ([]Event, bool) {
	if len(raw) > 8<<20 {
		return nil, false
	}
	var r struct {
		Height json.Number
		Txs    []struct {
			Code   json.Number
			Events []json.RawMessage
		} `json:"txs_results"`
		Final []json.RawMessage `json:"finalize_block_events"`
	}
	if json.Unmarshal(raw, &r) != nil || string(r.Height) != strconv.FormatInt(clock.Height, 10) {
		return nil, false
	}
	events := []Event{}
	scan := func(list []json.RawMessage) bool {
		for _, item := range list {
			if !bytes.Contains(item, []byte("packet")) && !bytes.Contains(item, []byte("write_acknowledgement")) {
				continue
			}
			var e abciEvent
			if json.Unmarshal(item, &e) != nil {
				return false
			}
			if x, ok := o.packet(e, clock, batch); ok {
				if len(events) >= MaxEvents {
					return false
				}
				events = append(events, x)
			}
		}
		return true
	}
	for _, tx := range r.Txs {
		if (tx.Code == "" || tx.Code == "0") && !scan(tx.Events) {
			return nil, false
		}
	}
	if !scan(r.Final) {
		return nil, false
	}
	return events, true
}

// Observe runs on the post-commit feed. Fills and mempool observations have
// no contemporaneous arrival time and must never enter latency statistics.
func (o *Observer) Observe(chain string, height int64, source string, at time.Time, raw json.RawMessage) {
	if o == nil || o.s.Chain != chain || height < 1 || at.UnixMilli() < 1 || (source != "local" && source != "stream" && source != "rpc") {
		return
	}
	c := Clock{height, at.UnixMilli()}
	var batch Discovery
	events, ok := o.parse(c, raw, &batch)
	o.mu.Lock()
	defer o.mu.Unlock()
	s := &o.s
	if !ok {
		s.Rejected++
		return
	}
	if n := len(s.Blocks); n > 0 {
		last := s.Blocks[n-1]
		if height <= last.Height {
			return
		}
		if c.Seen < last.Seen {
			s.Rejected++
			return
		}
		s.Gaps += height - last.Height - 1
	}
	if len(s.Blocks) >= MaxBlocks {
		s.Blocks = s.Blocks[1:]
	}
	s.Blocks = append(s.Blocks, c)
	o.discovery.merge(batch, s.Blocks[0].Height)
	s.Events = append(s.Events, events...)
	for len(s.Events) > MaxEvents || len(s.Events) > 0 && s.Events[0].Height < s.Blocks[0].Height {
		s.Events = s.Events[1:]
		s.Evicted++
	}
}

func (o *Observer) Snapshot() Snapshot {
	o.mu.RLock()
	defer o.mu.RUnlock()
	s := o.s
	s.Events = append([]Event{}, s.Events...)
	s.Blocks = append([]Clock{}, s.Blocks...)
	return s
}
func (o *Observer) Register(m *http.ServeMux) {
	if o == nil {
		return
	}
	o.RegisterDiscovery(m)
	m.HandleFunc("GET /ibc/observations", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(o.Snapshot())
	})
}

// Restore resumes an IBC-only observation window from a local checkpoint.
// The cursor is the last block whose results were processed.
func (o *Observer) Restore(s Snapshot, cursor int64) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if s.Chain != o.s.Chain || len(s.Blocks) == 0 || len(s.Blocks) > MaxBlocks || len(s.Events) > MaxEvents || s.Blocks[len(s.Blocks)-1].Height != cursor {
		return errors.New("wrong observation checkpoint")
	}
	times := map[int64]int64{}
	for i, b := range s.Blocks {
		if b.Seen <= 0 || b.Height < 1 || i > 0 && (b.Height != s.Blocks[i-1].Height+1 || b.Seen < s.Blocks[i-1].Seen) {
			return errors.New("invalid observation clock")
		}
		times[b.Height] = b.Seen
	}
	for _, e := range s.Events {
		if times[e.Height] != e.Seen || e.Seen <= 0 || o.peers[e.Src] != e.Dst || e.Src.Chain != s.Chain && e.Dst.Chain != s.Chain {
			return errors.New("event outside configured checkpoint")
		}
	}
	s.Blocks = append([]Clock(nil), s.Blocks...)
	s.Events = append([]Event(nil), s.Events...)
	o.s = s
	// The active checkpoint predates discovery and contains no passive events.
	o.discovery = Discovery{DroppedThrough: cursor}
	return nil
}
