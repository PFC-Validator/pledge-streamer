package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/native"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay"
)

type network struct {
	Testnet                           bool
	ID, Name, Mode, Feed, REST, Denom string
	Socket                            string `json:",omitempty"`
	MaxFee                            uint64
}
type config struct {
	Maintenance string
	Networks    []network
	Routes      []ibc.Route
	Pairs       [][2]string
}
type node struct {
	Testnet                                                                         bool
	ID, Name, Mode, Denom, Problem                                                  string
	Height, Last, Proof, P2P, Fallback, Failures, Verified, Gaps, Rejected, Evicted int64
	Events                                                                          int
	MaxFee                                                                          string
	Signer                                                                          bool
}
type endpoint struct {
	Chain, Channel, Connection, Client, Status, PeerConnection, PeerClient, Problem string
	ClientHeight                                                                    string
}
type packet struct {
	From, To, Channel, Destination, Sequence, State string
}
type link struct {
	Ends       [2]endpoint
	Open       bool
	Directions [2]ibc.Direction
	Pending    []packet
	Issues     []string
}
type maintenancePath struct {
	Chain, Client, Peer, Channel, Address, Error, LastTx string
	Checked, Expires, Refresh                            time.Time
	Pending                                              int
}
type maintenance struct {
	Live  bool
	Paths map[string]maintenancePath
}
type fleet struct {
	Maintenance *maintenance
	At, Scanned time.Time
	Nodes       []node
	Links       []link
	Pairs       [][2]string
}

var client = &http.Client{Timeout: 4 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

// Rate-limit each configured LCD independently. Local observer reads bypass
// this queue. A failed query never silently becomes an empty commitment list.
var limits sync.Map

func get(ctx context.Context, u string, out any) error {
	target, err := url.Parse(u)
	if err != nil {
		return err
	}
	if target.Scheme != "https" {
		return query(ctx, u, out)
	}
	type gate struct {
		sync.Mutex
		next time.Time
	}
	v, _ := limits.LoadOrStore(target.Host, &gate{})
	g := v.(*gate)
	for attempt := 0; attempt < 2; attempt++ {
		g.Lock()
		wait := time.Until(g.next)
		if wait < 0 {
			wait = 0
		}
		g.next = time.Now().Add(wait + 540*time.Millisecond)
		g.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
		err = query(ctx, u, out)
		if err == nil || err.Error() != "HTTP 429" && err.Error() != "HTTP 503" {
			return err
		}
	}
	return err
}
func query(ctx context.Context, u string, out any) error {
	req, e := http.NewRequestWithContext(ctx, "GET", u, nil)
	if e != nil {
		return e
	}
	r, e := client.Do(req)
	if e != nil {
		return e
	}
	defer r.Body.Close()
	if r.StatusCode != 200 {
		return fmt.Errorf("HTTP %d", r.StatusCode)
	}
	b, e := io.ReadAll(io.LimitReader(r.Body, 2<<20))
	if e != nil || len(b) >= 2<<20 {
		return errors.New("response exceeded limit")
	}
	return json.Unmarshal(b, out)
}
func pollNode(ctx context.Context, n network) (node, ibc.Snapshot) {
	x := node{Testnet: n.Testnet, ID: n.ID, Name: n.Name, Mode: n.Mode, Denom: n.Denom, MaxFee: strconv.FormatUint(n.MaxFee, 10), Signer: n.Socket != ""}
	var s ibc.Snapshot
	if n.Mode == "standby" {
		h, _, e := relay.StandbyCheckpoint(ctx, n.Feed)
		if e != nil {
			x.Problem = "Standby proof unavailable"
		} else {
			x.Height = h
			x.Proof = h - 1
			x.Last = time.Now().UnixMilli()
		}
		return x, s
	}
	if n.Mode == "ibc-only" || n.Mode == "proof-only" {
		var st struct {
			Provider  string    `json:"provider"`
			ProofOnly bool      `json:"proof_only"`
			ID        string    `json:"chain_id"`
			H         int64     `json:"verified_height"`
			Proof     int64     `json:"verified_store_height"`
			Blocks    int64     `json:"p2p_blocks"`
			Fallback  int64     `json:"rpc_fallback_blocks"`
			Failures  int64     `json:"failed_checks"`
			Verified  int64     `json:"verified_packets"`
			Time      time.Time `json:"block_time"`
		}
		err := get(ctx, n.Feed+"/status", &st)
		_, profileErr := native.ForChain(n.ID)
		embedded := profileErr == nil && n.Testnet && st.Provider == "embedded"
		if err != nil || st.ID != n.ID || st.ProofOnly != (n.Mode == "proof-only" && !embedded) || st.Proof < 1 || st.Proof >= st.H || st.H-st.Proof > 11 || time.Since(st.Time) > time.Minute || time.Until(st.Time) > 10*time.Second {
			x.Problem = "Proof unavailable or stale"
			return x, s
		} else {
			if embedded {
				x.Mode = "embedded"
			}
			if st.ProofOnly {
				x.Last = st.Time.UnixMilli()
			}
			x.Height = st.H
			x.Proof = st.Proof
			x.P2P = st.Blocks
			x.Fallback = st.Fallback
			x.Failures = st.Failures
			x.Verified = st.Verified
		}
	}
	if x.Mode != "proof-only" {
		if get(ctx, n.Feed+"/ibc/observations", &s) != nil || s.Chain != n.ID || len(s.Blocks) == 0 || len(s.Blocks) > ibc.MaxBlocks || len(s.Events) > ibc.MaxEvents {
			x.Problem = "Feed unavailable or wrong chain"
			return x, ibc.Snapshot{}
		}
		last := s.Blocks[len(s.Blocks)-1]
		if x.Height == 0 {
			x.Height = last.Height
		} else if last.Height > x.Height {
			x.Problem = "Feed ahead of verified height"
			return x, ibc.Snapshot{}
		}
		x.Last = last.Seen
		x.Gaps = s.Gaps
		x.Rejected = s.Rejected
		x.Evicted = s.Evicted
		x.Events = len(s.Events)
	}
	if x.Height <= 0 || time.Since(time.UnixMilli(x.Last)) > 30*time.Second || x.Last > time.Now().UnixMilli()+1000 {
		x.Problem = "Stale observations"
	}
	return x, s
}
func channelPath(base, ch string) string {
	return base + "/ibc/core/channel/v1/channels/" + ch + "/ports/transfer"
}

var connID = regexp.MustCompile(`^connection-[0-9]+$`)
var clientID = regexp.MustCompile(`^07-tendermint-[0-9]+$`)

func inspect(ctx context.Context, base string, local, peer ibc.End) endpoint {
	x := endpoint{Chain: local.Chain, Channel: local.Channel, Problem: "Channel unavailable"}
	if base == "" {
		return x
	}
	var a struct {
		Channel struct {
			State, Ordering, Version string
			Hops                     []string `json:"connection_hops"`
			Counterparty             struct {
				Port    string `json:"port_id"`
				Channel string `json:"channel_id"`
			}
		}
	}
	if get(ctx, channelPath(base, local.Channel), &a) != nil {
		return x
	}
	ch := a.Channel
	if ch.State != "STATE_OPEN" || ch.Ordering != "ORDER_UNORDERED" || ch.Version != "ics20-1" || ch.Counterparty.Port != "transfer" || ch.Counterparty.Channel != peer.Channel || len(ch.Hops) != 1 || !connID.MatchString(ch.Hops[0]) {
		x.Problem = "Channel closed or mismatched"
		return x
	}
	x.Connection = ch.Hops[0]
	x.Problem = "Connection unavailable or unsupported"
	var b struct {
		Connection struct {
			State        string
			Delay        string `json:"delay_period"`
			Client       string `json:"client_id"`
			Counterparty struct {
				Client     string `json:"client_id"`
				Connection string `json:"connection_id"`
			}
		}
	}
	if get(ctx, base+"/ibc/core/connection/v1/connections/"+x.Connection, &b) != nil || b.Connection.State != "STATE_OPEN" || b.Connection.Delay != "0" || !clientID.MatchString(b.Connection.Client) {
		return x
	}
	x.Client = b.Connection.Client
	x.PeerConnection = b.Connection.Counterparty.Connection
	x.PeerClient = b.Connection.Counterparty.Client
	x.Problem = "Client unavailable or mismatched"
	var c struct {
		Client struct {
			ID     string `json:"chain_id"`
			Latest struct {
				H string `json:"revision_height"`
			} `json:"latest_height"`
		} `json:"client_state"`
	}
	if get(ctx, base+"/ibc/core/client/v1/client_states/"+x.Client, &c) != nil || c.Client.ID != peer.Chain {
		return x
	}
	x.ClientHeight = c.Client.Latest.H
	var d struct{ Status string }
	if get(ctx, base+"/ibc/core/client/v1/client_status/"+x.Client, &d) != nil || d.Status == "" {
		return x
	}
	x.Status = d.Status
	x.Problem = ""
	return x
}
func sequence(v string) bool {
	n, e := strconv.ParseUint(v, 10, 64)
	return e == nil && n > 0 && strconv.FormatUint(n, 10) == v
}

// Reconcile source commitments even when the originating event has aged out.
// A receipt by itself never establishes that an acknowledgement is relayable.
func pending(ctx context.Context, src, dst endpoint, a, b string) ([]packet, string) {
	var found []packet
	source, target := channelPath(a, src.Channel), channelPath(b, dst.Channel)
	cursor := ""
	partial := src.Chain + " · partial scan"
	seen := map[string]bool{}
	for page := 0; page < 4; page++ {
		var v struct {
			Commitments []struct {
				Sequence string
				Channel  string `json:"channel_id"`
				Port     string `json:"port_id"`
				Data     []byte
			}
			Pagination *struct {
				Next string `json:"next_key"`
			}
		}
		if get(ctx, source+"/packet_commitments?pagination.limit=50&pagination.key="+url.QueryEscape(cursor), &v) != nil || v.Pagination == nil || v.Commitments == nil || len(v.Commitments) > 50 {
			return found, partial
		}
		seq := []string{}
		for _, c := range v.Commitments {
			if !sequence(c.Sequence) || seen[c.Sequence] || c.Channel != src.Channel || c.Port != "transfer" || len(c.Data) != 32 {
				return found, partial
			}
			seen[c.Sequence] = true
			seq = append(seq, c.Sequence)
		}
		if len(seq) > 0 {
			var missing struct{ Sequences []string }
			e := get(ctx, target+"/packet_commitments/"+strings.Join(seq, ",")+"/unreceived_packets", &missing)
			states := map[string]string{}
			if e == nil && missing.Sequences != nil {
				for _, id := range missing.Sequences {
					if !seen[id] {
						return found, partial
					}
					states[id] = "Receive or timeout"
				}
				var ack struct {
					Acknowledgements []struct {
						Sequence string
						Data     []byte
						Channel  string `json:"channel_id"`
						Port     string `json:"port_id"`
					}
				}
				q := url.Values{}
				for _, id := range seq {
					q.Add("packet_commitment_sequences", id)
				}
				if get(ctx, target+"/packet_acknowledgements?"+q.Encode(), &ack) == nil && ack.Acknowledgements != nil {
					for _, id := range seq {
						if states[id] == "" {
							states[id] = "Received · no ack hash"
						}
					}
					for _, item := range ack.Acknowledgements {
						if item.Channel == dst.Channel && item.Port == "transfer" && len(item.Data) == 32 && states[item.Sequence] == "Received · no ack hash" {
							states[item.Sequence] = "Relay acknowledgement"
						}
					}
				}
			}
			for _, id := range seq {
				state := states[id]
				if state == "" {
					state = "Unresolved"
				}
				found = append(found, packet{src.Chain, dst.Chain, src.Channel, dst.Channel, id, state})
			}
		}
		cursor = v.Pagination.Next
		if cursor == "" {
			for _, p := range found {
				if p.State == "Unresolved" {
					return found, partial
				}
			}
			return found, ""
		}
	}
	return found, partial
}

func parallel(n int, fn func(int)) {
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); fn(i) }()
	}
	wg.Wait()
}
func (c config) observe(ctx context.Context) (fleet, map[string]ibc.Snapshot) {
	f := fleet{At: time.Now().UTC(), Nodes: make([]node, len(c.Networks)), Pairs: c.Pairs}
	snaps := make([]ibc.Snapshot, len(c.Networks))
	parallel(len(snaps), func(i int) { f.Nodes[i], snaps[i] = pollNode(ctx, c.Networks[i]) })
	byID := map[string]ibc.Snapshot{}
	for i, n := range c.Networks {
		byID[n.ID] = snaps[i]
	}
	if c.Maintenance != "" {
		var m maintenance
		if get(ctx, c.Maintenance+"/status", &m) == nil && len(m.Paths) <= 64 {
			f.Maintenance = &m
		}
	}
	return f, byID
}
func (c config) scan(ctx context.Context) []link {
	links := make([]link, len(c.Routes))
	parallel(len(links), func(i int) {
		r := c.Routes[i]
		l := &links[i]
		ends := []ibc.End{r.A, r.B}
		bases := []string{c.net(r.A.Chain).REST, c.net(r.B.Chain).REST}
		parallel(2, func(j int) { l.Ends[j] = inspect(ctx, bases[j], ends[j], ends[1-j]) })
		a, b := l.Ends[0], l.Ends[1]
		l.Open = a.Problem == "" && b.Problem == "" && a.PeerConnection == b.Connection && b.PeerConnection == a.Connection && a.PeerClient == b.Client && b.PeerClient == a.Client
		if !l.Open {
			l.Issues = []string{"Both ends not confirmed"}
			return
		}
		var lists [2][]packet
		var warnings [2]string
		parallel(2, func(j int) { lists[j], warnings[j] = pending(ctx, l.Ends[j], l.Ends[1-j], bases[j], bases[1-j]) })
		for j := range lists {
			l.Pending = append(l.Pending, lists[j]...)
			if warnings[j] != "" {
				l.Issues = append(l.Issues, warnings[j])
			}
		}
	})
	return links
}
func (c config) net(id string) network {
	for _, n := range c.Networks {
		if n.ID == id {
			return n
		}
	}
	return network{}
}
