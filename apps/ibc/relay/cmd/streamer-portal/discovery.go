package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
)

// The bridge forwards one fixed read method, never an arbitrary URL or raw
// response. Unknown fields, including any future packet contents, stay local.
func proxyDiscovery(b Bridge, client *http.Client) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("after")
		after, err := strconv.ParseInt(q, 10, 64)
		if err != nil || after < 0 || r.URL.RawQuery != "after="+strconv.FormatInt(after, 10) {
			http.Error(w, "invalid cursor", 400)
			return
		}
		var d ibc.Discovery
		code := fetchJSON(r.Context(), client, b.Observer+"/ibc/discovery?after="+q, &d)
		if code == 404 || code == 405 {
			http.NotFound(w, r)
			return
		}
		if code != 200 || d.Chain != b.Chain || len(d.Events) > ibc.MaxDiscoveryEvents {
			http.Error(w, "discovery unavailable", 503)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(d)
	}
}

type counterparty struct {
	Local         string `json:"local"` // Reader slug, never inferred from a channel number alone.
	Channel       string `json:"channel"`
	Port          string `json:"port,omitempty"`
	Remote        string `json:"remote"`
	RemoteChannel string `json:"remote_channel"`
	RemotePort    string `json:"remote_port,omitempty"`
	Name          string `json:"name,omitempty"`
}
type endpointPair struct{ Local, Channel, Port, RemoteChannel, RemotePort string }
type discoveredPath struct {
	packetPath
	SourcePort      string `json:"source_port"`
	DestinationPort string `json:"destination_port"`
}
type discoveredScore struct {
	Estimated int `json:"estimated_packets,omitempty"`
	attribution
	Relayers []*signerScore `json:"relayers"`

	discoveredPath
	stats
	Coverage        string   `json:"coverage"`
	ObservedOn      []string `json:"observed_on"`
	SourceName      string   `json:"source_name"`
	DestinationName string   `json:"destination_name"`
	PacketCount     int      `json:"packet_count"`
	LastSeen        int64    `json:"last_seen_ms"`
}

type discoveryHealth struct {
	RepairPending int    `json:"discovery_repair_pending"`
	Source        string `json:"discovery_source"`
	Status        string `json:"discovery_status"`
	Height        int64  `json:"discovery_height"`
	Seen          int64  `json:"discovery_seen_ms"`
	Gaps          int64  `json:"discovery_gaps"`
	Rejected      int64  `json:"discovery_rejected"`
	Evicted       int64  `json:"discovery_evicted"`
}

// Fixed size per packet, independent of packet contents. Sequences are scoped
// by both ports, channels and direction. Never merged into relay history.
type packetTimes struct {
	RecvMemo, AckMemo                 string `json:",omitempty"`
	RecvEvidence, AckEvidence         string `json:",omitempty"`
	RecvPosition, AckPosition         int    `json:",omitempty"`
	Estimated                         bool   `json:",omitempty"`
	Send, Recv, Written, Ack, Timeout int64
	RecvHeight, AckHeight             int64
	RecvSigner, AckSigner             string
}

func (t packetTimes) latest() int64 { return max(t.Send, t.Recv, t.Written, t.Ack, t.Timeout) }

type discoveryState struct {
	peers        map[endpointPair]string
	names        map[string]string
	packets      map[discoveredPath]map[uint64]packetTimes
	count        int
	dropped      int64
	dirty        bool
	storageError bool
	clocks       map[string][]ibc.Clock
	repairs      map[string]map[int64]int64
}

const discoveryPathLimit = 4096

var portID = regexp.MustCompile(`^[a-zA-Z0-9._+#[\]<>-]{2,128}$`)

func (a *Analytics) setCounterparties(list []counterparty) error {
	d := &a.discovery
	d.clocks = map[string][]ibc.Clock{}
	d.repairs = map[string]map[int64]int64{}
	d.packets = make(map[discoveredPath]map[uint64]packetTimes)
	d.peers = map[endpointPair]string{}
	d.names = map[string]string{"unknown": "Unidentified"}
	locals := map[string]string{}
	for _, f := range a.feeds {
		locals[f.Slug] = f.Chain
		d.names[f.Chain] = f.Name
	}
	for _, p := range list {
		if p.Port == "" {
			p.Port = "transfer"
		}
		if p.RemotePort == "" {
			p.RemotePort = "transfer"
		}
		chain := locals[p.Local]
		key := endpointPair{chain, p.Channel, p.Port, p.RemoteChannel, p.RemotePort}
		if chain == "" || chain == p.Remote || !feedID.MatchString(p.Remote) || p.Remote == "unknown" || !channelNumber.MatchString(p.Channel) || !channelNumber.MatchString(p.RemoteChannel) || !portID.MatchString(p.Port) || !portID.MatchString(p.RemotePort) || len(p.Name) > 128 {
			return errors.New("invalid counterparty")
		}
		if prior := d.peers[key]; prior != "" && prior != p.Remote {
			return errors.New("conflicting counterparty")
		}
		d.peers[key] = p.Remote
		// A match on all four port/channel identifiers is also valid in reverse.
		if a.known[p.Remote] {
			rev := endpointPair{p.Remote, p.RemoteChannel, p.RemotePort, p.Channel, p.Port}
			if prior := d.peers[rev]; prior != "" && prior != chain {
				return errors.New("conflicting reverse counterparty")
			}
			d.peers[rev] = chain
		} else if p.Name != "" {
			d.names[p.Remote] = p.Name
		}
	}
	return nil
}

func (a *Analytics) discoveryPath(chain string, e ibc.Observation) (discoveredPath, bool) {
	p := discoveredPath{packetPath: packetPath{SourceChannel: e.SrcChannel, DestinationChannel: e.DstChannel}, SourcePort: e.SrcPort, DestinationPort: e.DstPort}
	dest := e.Kind == ibc.Receive || e.Kind == ibc.WriteAck
	pair := endpointPair{chain, e.SrcChannel, e.SrcPort, e.DstChannel, e.DstPort}
	if dest {
		pair = endpointPair{chain, e.DstChannel, e.DstPort, e.SrcChannel, e.SrcPort}
	}
	if pair.Port == "transfer" && pair.RemotePort == "transfer" {
		for r := range a.routes {
			if r.Source == chain && r.SourceChannel == pair.Channel && r.DestinationChannel == pair.RemoteChannel {
				return p, false
			}
		}
	}
	peer := a.discovery.peers[pair]
	if peer == "" {
		peer = "unknown"
	}
	p.Source, p.Destination = chain, peer
	if dest {
		p.Source, p.Destination = peer, chain
	}
	return p, true
}

func (a *Analytics) ingestDiscovery(s ibc.Discovery, h *feedHealth, now int64) string {
	d := &a.discovery
	health := &h.discoveryHealth
	if s.Chain != h.Chain || len(s.Events) > ibc.MaxDiscoveryEvents || s.Height < 0 || s.Seen < 0 || s.Seen > now+2000 || s.DroppedThrough > s.Height || s.Gaps < 0 || s.Rejected < 0 || s.Evicted < 0 {
		return "invalid"
	}
	if s.Height == 0 && len(s.Events) == 0 {
		return "empty"
	}
	if s.Height < health.Height {
		return "stale"
	}
	if s.Seen == 0 {
		return "invalid"
	}
	for _, e := range s.Events {
		switch e.Kind {
		case ibc.Send, ibc.Receive, ibc.WriteAck, ibc.Acknowledge, ibc.Timeout:
		default:
			return "invalid"
		}
		seq, err := strconv.ParseUint(e.Sequence, 10, 64)
		if err != nil || seq == 0 || strconv.FormatUint(seq, 10) != e.Sequence || e.Height <= 0 || e.Height > s.Height || e.Seen <= 0 || e.Seen > s.Seen || !portID.MatchString(e.SrcPort) || !portID.MatchString(e.DstPort) || !channelNumber.MatchString(e.SrcChannel) || !channelNumber.MatchString(e.DstChannel) {
			return "invalid"
		}
	}
	if s.DroppedThrough > health.Height {
		a.queueGap(h.Chain, health.Height, s.DroppedThrough, now)
	}
	for _, e := range s.Events {
		if e.Seen > now-retentionMS {
			a.storeEvent(h.Chain, e)
		}
	}
	// Persist even empty advances. A restart must not turn ordinary ring
	// eviction into a gap when no events occurred since the last write.
	if health.Height != s.Height {
		d.dirty = true
	}
	if d.count > packetLimit {
		d.cleanup(now)
	}
	health.Height, health.Seen, health.Gaps, health.Rejected, health.Evicted = s.Height, s.Seen, s.Gaps, s.Rejected, s.Evicted
	if now-s.Seen > 30000 {
		return "stale"
	}
	return "fresh"
}

func (a *Analytics) pollDiscovery(ctx context.Context, f Feed) {
	const suffix = "/ibc/observations"
	if !strings.HasSuffix(f.Observations, suffix) {
		return
	}
	a.mu.RLock()
	cursor := a.health[f.Chain].discoveryHealth.Height
	a.mu.RUnlock()
	target := strings.TrimSuffix(f.Observations, suffix) + "/ibc/discovery?after=" + strconv.FormatInt(cursor, 10)
	var s ibc.Discovery
	code := fetchJSON(ctx, a.clients[f.Chain], target, &s)
	a.mu.Lock()
	defer a.mu.Unlock()
	h := a.health[f.Chain]
	status := "unavailable"
	switch code {
	case 200:
		status = a.ingestDiscovery(s, &h, time.Now().UnixMilli())
	case 404, 405:
		status = "unsupported"
	case 503:
		status = "syncing"
	}
	h.discoveryHealth.Status = status
	a.health[f.Chain] = h
}

func (d *discoveryState) cleanup(now int64) {
	cutoff := now - retentionMS
	for _, m := range d.repairs {
		for height, at := range m {
			if at != missingClock && at <= cutoff {
				delete(m, height)
				d.dirty = true
			}
		}
	}
	if d.count > packetLimit {
		times := make([]int64, 0, d.count)
		for _, rows := range d.packets {
			for _, t := range rows {
				times = append(times, t.latest())
			}
		}
		sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
		cutoff = max(cutoff, times[len(times)-packetLimit*95/100])
		d.dropped = max(d.dropped, cutoff)
	}
	for path, rows := range d.packets {
		for seq, t := range rows {
			if t.latest() <= cutoff {
				delete(rows, seq)
				d.count--
				d.dirty = true
			}
		}
		if len(rows) == 0 {
			delete(d.packets, path)
		}
	}
}

func (a *Analytics) discovered(report *analyticsReport, begin, now int64, source, destination string, chains map[string]*chainScore, width int64, signers signerIndex) {
	d := &a.discovery
	report.DiscoveryTruncated = report.DiscoveryTruncated || d.dropped > 0 && d.dropped >= begin
	report.Discovered = []*discoveredScore{}
	name := func(id string) string {
		if n := d.names[id]; n != "" {
			return n
		}
		return id
	}
	for p, rows := range d.packets {
		if source != "" && source != p.Source || destination != "" && destination != p.Destination {
			continue
		}
		score := &discoveredScore{discoveredPath: p, Coverage: "partial", SourceName: name(p.Source), DestinationName: name(p.Destination)}
		wallets := signerIndex{}
		credit := func(chain, signer, memo, evidence string, ack bool, value *int64, at, height int64, position int) {
			if chains[chain] == nil {
				return
			}
			// The port pair identifies the protocol. A wasm memo on a standard
			// transfer remains a transfer, even when execution calls a contract.
			var scope softwareTotals
			switch {
			case p.SourcePort == "transfer" && p.DestinationPort == "transfer":
				scope = chains[chain].Transfers
			case strings.HasPrefix(p.SourcePort, "wasm.") || strings.HasPrefix(p.DestinationPort, "wasm."):
				scope = chains[chain].Contracts
			}
			if signer == "" || signer == "!" {
				if p.SourcePort == "transfer" && p.DestinationPort == "transfer" {
					report.Comparison.add(p.packetPath, chain, "Unknown", ack, value, at)
				}
				chains[chain].Market.add("Unknown", ack, value)
				if scope != nil {
					scope.add("Unknown", ack, value)
				}
				return
			}
			wallets.add(chain, signer, ack, value)
			signers.add(chain, signer, ack, value)
			chains[chain].signers.add(chain, signer, ack, value)
			software := a.creditLeg(p, chain, signer, memo, "", evidence, ack, value, &report.attribution, &score.attribution, &chains[chain].attribution)
			if p.SourcePort == "transfer" && p.DestinationPort == "transfer" {
				report.Comparison.add(p.packetPath, chain, software, ack, value, at)
			}
			chains[chain].Operations.index(height, position, software)
			chains[chain].Market.add(software, ack, value)
			if scope != nil {
				scope.add(software, ack, value)
			}
		}
		record := func(chain string, at int64, add func(*stats)) {
			add(&score.stats)
			if c := chains[chain]; c != nil {
				add(&c.stats)
				add(&c.Series[(at-begin-1)/width].stats)
			}
		}
		var src, dst bool
		for _, t := range rows {
			last := t.latest()
			if last <= begin || last > now {
				continue
			}
			score.LastSeen = max(score.LastSeen, last)
			score.PacketCount++
			measured := func(start, end int64) *int64 {
				if t.Estimated {
					return nil
				}
				return elapsed(start, end)
			}
			if t.Estimated {
				score.Estimated++
			}
			if t.Send > begin {
				record(p.Source, t.Send, func(s *stats) { s.Sent++ })
				src = true
			}
			if t.Timeout > begin {
				if c := chains[p.Source]; c != nil {
					c.Operations.TimeoutAge.add(measured(t.Send, t.Timeout))
				}
				record(p.Source, t.Timeout, func(s *stats) { s.Timeouts++ })
				src = true
			}
			if t.Recv > begin {
				if t.RecvHeight == 0 && chains[p.Destination] != nil {
					chains[p.Destination].MissingHeight++
				}
				credit(p.Destination, t.RecvSigner, t.RecvMemo, t.RecvEvidence, false, measured(t.Send, t.Recv), t.Recv, t.RecvHeight, t.RecvPosition)
				record(p.Destination, t.Recv, func(s *stats) { s.Receive.add(measured(t.Send, t.Recv)) })
				dst = true
			}
			if t.Written > begin {
				dst = true
			}
			if t.Ack > begin {
				if t.AckHeight == 0 && chains[p.Source] != nil {
					chains[p.Source].MissingHeight++
				}
				credit(p.Source, t.AckSigner, t.AckMemo, t.AckEvidence, true, measured(t.Written, t.Ack), t.Ack, t.AckHeight, t.AckPosition)
				record(p.Source, t.Ack, func(s *stats) {
					s.Ack.add(measured(t.Written, t.Ack))
					src = true
					if t.Send > 0 {
						s.Roundtrip.add(measured(t.Send, t.Ack))
					}
				})
			}
		}
		if score.PacketCount == 0 {
			continue
		}
		if src {
			score.ObservedOn = append(score.ObservedOn, p.Source)
		}
		if dst {
			score.ObservedOn = append(score.ObservedOn, p.Destination)
		}
		if a.health[p.Source].discoveryHealth.Height > 0 && a.health[p.Destination].discoveryHealth.Height > 0 {
			score.Coverage = "full"
		}
		score.finish()
		score.Relayers = wallets.list()
		score.attribution.finalize()
		report.Discovered = append(report.Discovered, score)
	}
	sort.Slice(report.Discovered, func(i, j int) bool {
		x, y := report.Discovered[i], report.Discovered[j]
		if x.PacketCount != y.PacketCount {
			return x.PacketCount > y.PacketCount
		}
		return fmt.Sprint(x.discoveredPath) < fmt.Sprint(y.discoveredPath)
	})
}
