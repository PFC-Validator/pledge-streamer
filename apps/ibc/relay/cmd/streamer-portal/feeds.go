package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Feed struct {
	ArchiveSigners bool     `json:"archive_signers,omitempty"`
	MemoRPC        string   `json:"memo_rpc,omitempty"`
	BridgeResults  bool     `json:"bridge_results,omitempty"`
	Chain          string   `json:"chain"`
	Name           string   `json:"name"`
	Slug           string   `json:"slug,omitempty"`
	Mode           string   `json:"mode"`
	Observations   string   `json:"observations"`
	Races          []string `json:"races,omitempty"`
	TLS            string   `json:"tls,omitempty"`
}
type feedHealth struct {
	Memo *memoTotals `json:"memo_collection,omitempty"`
	discoveryHealth
	Chain     string `json:"chain"`
	Name      string `json:"name"`
	Slug      string `json:"slug"`
	Mode      string `json:"mode"`
	Status    string `json:"status"`
	Height    int64  `json:"height"`
	Seen      int64  `json:"seen_ms"`
	Gaps      int64  `json:"gaps"`
	Rejected  int64  `json:"rejected"`
	Evicted   int64  `json:"evicted"`
	RaceFeeds int    `json:"race_feeds"`
	RaceReady int    `json:"race_ready"`
}
type savedObservation struct {
	Packet   packet
	Conflict bool
}
type portalState struct {
	Networks map[string]string
	History  []savedObservation
	Dropped  int64
}
type Analytics struct {
	relayChannels []relayChannel
	relayGaps     []relayGap

	memoStats    map[string]memoTotals
	memoSlots    chan struct{}
	owners       directory
	adapters     map[string]*localDiscovery
	discovery    discoveryState
	routes       map[packetPath]bool
	renderMu     sync.Mutex
	cached       map[string]renderedReport
	demo         bool
	mu           sync.RWMutex
	feeds        []Feed
	known        map[string]bool
	clients      map[string]*http.Client
	health       map[string]feedHealth
	history      map[packetKey]savedObservation
	file         string
	dropped      int64
	storageError bool
	dirty        bool
}

var feedID = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)
var channelNumber = regexp.MustCompile(`^channel-(0|[1-9][0-9]{0,19})$`)
var addressPattern = regexp.MustCompile(`^[a-z0-9]{1,40}1[a-z0-9]{30,80}$`)

const packetLimit = 100000
const retentionMS = int64(7 * 24 * 3600000)

func NewAnalytics(feeds []Feed, file string) (*Analytics, error) {
	a := &Analytics{memoStats: map[string]memoTotals{}, memoSlots: make(chan struct{}, 6), adapters: map[string]*localDiscovery{}, file: file, feeds: append([]Feed(nil), feeds...), health: map[string]feedHealth{}, known: map[string]bool{}, clients: map[string]*http.Client{}, history: map[packetKey]savedObservation{}}
	if len(feeds) > 64 {
		return nil, errors.New("too many readers")
	}
	slugs := map[string]bool{}
	for i := range a.feeds {
		f := &a.feeds[i]
		if f.Slug == "" {
			f.Slug = f.Chain
		}
		if !feedID.MatchString(f.Chain) || !feedID.MatchString(f.Slug) || a.known[f.Chain] || slugs[f.Slug] || len(f.Races) > 32 {
			return nil, errors.New("invalid or duplicate reader identity")
		}
		a.known[f.Chain] = true
		slugs[f.Slug] = true
		h := feedHealth{discoveryHealth: discoveryHealth{Status: "unsupported", Source: "observer"}, Chain: f.Chain, Name: f.Name, Slug: f.Slug, Mode: f.Mode, Status: "unsupported", RaceFeeds: len(f.Races)}
		if f.ArchiveSigners && (f.MemoRPC == "" || f.Mode != "verified external") {
			return nil, errors.New("archive_signers requires verified external mode and memo_rpc")
		}
		if f.MemoRPC != "" {
			if _, err := newMemoReader(Bridge{ExecutionRPC: f.MemoRPC}, nil); err != nil {
				return nil, err
			}
		}
		if f.BridgeResults || f.MemoRPC != "" {
			u, e := url.Parse(f.Observations)
			if e != nil || f.TLS == "" || u.Scheme != "https" || u.EscapedPath() != "/ibc/observations" || !strings.HasSuffix(f.Observations, "/ibc/observations") {
				return nil, errors.New("discovery requires a dedicated mTLS bridge")
			}
		}
		if f.Observations != "" {
			for _, target := range append([]string{f.Observations}, f.Races...) {
				if checkFeedOrigin(target, f.TLS) != nil {
					return nil, fmt.Errorf("invalid private endpoint for %s", f.Chain)
				}
			}
			c, e := feedClient(*f)
			if e != nil {
				return nil, e
			}
			c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
			a.clients[f.Chain] = c
			if f.BridgeResults {
				origin := strings.TrimSuffix(f.Observations, "/ibc/observations")
				d, err := newLocalDiscovery(f.Chain, origin, c)
				if err != nil {
					return nil, err
				}
				d.mesh = true
				a.adapters[f.Chain] = d
				h.discoveryHealth.Source = "bridge results"
			}
			h.Status = "unavailable"
		}
		a.health[f.Chain] = h
	}
	if file != "" {
		b, e := os.ReadFile(file)
		if e != nil && !errors.Is(e, os.ErrNotExist) {
			return nil, e
		}
		if e == nil {
			var s portalState
			if json.Unmarshal(b, &s) != nil || len(s.History) > packetLimit || len(s.Networks) == 0 {
				return nil, errors.New("invalid portal history")
			}
			for _, f := range a.feeds {
				if prior, ok := s.Networks[f.Chain]; ok && f.Slug != prior {
					return nil, errors.New("history belongs to another network")
				}
			}
			for _, entry := range s.History {
				k := entry.Packet.packetKey
				if !a.valid(k) || s.Networks[k.Source] == "" || s.Networks[k.Destination] == "" {
					return nil, errors.New("unexpected history path")
				}
				a.history[k] = entry
			}
			a.dropped = s.Dropped
		}
	}
	return a, nil
}

// Called once at startup before any readers run.
func (a *Analytics) setRoutes(routes []ibc.Route) {
	a.routes = map[packetPath]bool{}
	for _, r := range routes {
		if !a.known[r.A.Chain] || !a.known[r.B.Chain] {
			continue
		}
		a.routes[keyOf(r.A, r.B, "").packetPath] = true
		a.routes[keyOf(r.B, r.A, "").packetPath] = true
	}
}
func (a *Analytics) valid(k packetKey) bool {
	n, e := strconv.ParseUint(k.Sequence, 10, 64)
	return e == nil && n > 0 && strconv.FormatUint(n, 10) == k.Sequence && a.known[k.Source] && a.known[k.Destination] && k.Source != k.Destination && channelNumber.MatchString(k.SourceChannel) && channelNumber.MatchString(k.DestinationChannel)
}
func keyOf(src, dst ibc.End, seq string) packetKey {
	return packetKey{packetPath{src.Chain, dst.Chain, src.Channel, dst.Channel}, seq}
}
func (a *Analytics) record(ev ibc.Event, signer string) {
	k := keyOf(ev.Src, ev.Dst, ev.Sequence)
	v := a.history[k]
	if v.Conflict {
		return
	}
	before := v
	p := &v.Packet
	p.packetKey = k
	var at, height *int64
	switch ev.Kind {
	case ibc.Send:
		at, height = &p.Send, &p.SendHeight
	case ibc.Receive:
		at, height = &p.Recv, &p.RecvHeight
	case ibc.WriteAck:
		at, height = &p.Written, &p.WriteAckHeight
	case ibc.Acknowledge:
		at, height = &p.Acknowledged, &p.AckHeight
	case ibc.Timeout:
		at = &p.Timeout
	default:
		return
	}
	if *at != 0 && (height != nil && *height != ev.Height || ev.Kind == ibc.WriteAck && ev.Ack != p.Result) {
		v.Conflict = true
	}
	if !v.Conflict && ev.Kind == ibc.Receive && p.RecvEstimated {
		p.Recv, p.RecvEstimated = ev.Seen, false
	}
	if !v.Conflict && ev.Kind == ibc.Acknowledge && p.AckEstimated {
		p.Acknowledged, p.AckEstimated = ev.Seen, false
	}
	if *at == 0 {
		*at = ev.Seen
		if height != nil {
			*height = ev.Height
		}
		if ev.Kind == ibc.WriteAck {
			p.Result = ev.Ack
		}
	}
	if signer != "" {
		if ev.Kind == ibc.Receive {
			p.RecvSigner = signer
		}
		if ev.Kind == ibc.Acknowledge {
			p.AckSigner = signer
		}
	}
	if p.Timeout > 0 && (p.Recv > 0 || p.Acknowledged > 0 || p.Written > 0) {
		v.Conflict = true
	}
	if v != before {
		a.history[k] = v
		a.dirty = true
	}
}
func (a *Analytics) demoAdd(chain string, event ibc.Event, signer string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.valid(keyOf(event.Src, event.Dst, event.Sequence)) {
		return
	}
	a.demo = true
	a.record(event, signer)
	h := a.health[chain]
	h.Status = "fresh"
	h.Seen = time.Now().UnixMilli()
	h.Height = max(h.Height, event.Height)
	a.health[chain] = h
}

type raceInput struct {
	Chain string `json:"chain"`
	Mode  string `json:"mode"`
	Rows  []struct {
		Source      ibc.End `json:"source"`
		Destination ibc.End `json:"destination"`
		Sequence    string  `json:"sequence"`
		Kind        string  `json:"kind"`
		Winner      struct {
			CommitMS int64  `json:"estimated_commit_ms,omitempty"`
			Index    *int   `json:"tx_index,omitempty"`
			Memo     string `json:"relay_memo,omitempty"`
			Sample   string `json:"rpc_memo_sample,omitempty"`
			Height   int64  `json:"height"`
			Signer   string `json:"event_signer"`
			Gap      string `json:"gap"`
		} `json:"winner"`
	} `json:"races"`
}

// Only attach a signer to a matching successful event observed at the exact
// height. An attempt, simulation or fee payment does not establish a winner.
func (a *Analytics) race(in raceInput) {
	for _, r := range in.Rows {
		if r.Source.PortID() != "transfer" || r.Destination.PortID() != "transfer" {
			continue
		}
		k := keyOf(r.Source, r.Destination, r.Sequence)
		v, ok := a.history[k]
		w := r.Winner
		if !ok || w.Gap != "" || w.Height < 1 || !addressPattern.MatchString(w.Signer) {
			continue
		}
		var signer, memo, sample *string
		switch {
		case r.Kind == "recv" && k.Destination == in.Chain && v.Packet.RecvHeight == w.Height:
			signer, memo, sample = &v.Packet.RecvSigner, &v.Packet.RecvMemo, &v.Packet.RecvSample
		case r.Kind == "ack" && k.Source == in.Chain && v.Packet.AckHeight == w.Height:
			signer, memo, sample = &v.Packet.AckSigner, &v.Packet.AckMemo, &v.Packet.AckSample
		default:
			continue
		}
		before := v
		if *signer == "" {
			*signer = w.Signer
		} else if *signer != w.Signer {
			*signer = "!"
			*memo, *sample = "", ""
		}
		if *signer == w.Signer && *memo == "" && w.Index != nil && *w.Index >= 0 {
			*memo = cleanMemo(w.Memo)
			if *memo != "" {
				*sample = ""
			} else if *sample == "" {
				*sample = cleanMemo(w.Sample)
			}
		}
		if v == before {
			continue
		}
		a.history[k] = v
		a.dirty = true
	}
}
func fetchJSON(ctx context.Context, c *http.Client, target string, v any) int {
	q, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	req, e := http.NewRequestWithContext(q, "GET", target, nil)
	if e != nil {
		return 0
	}
	resp, e := c.Do(req)
	if e != nil {
		return 0
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return resp.StatusCode
	}
	const limit = 8 << 20
	b, e := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if e != nil || len(b) > limit || json.Unmarshal(b, v) != nil {
		return 0
	}
	return 200
}
func (a *Analytics) ingest(s ibc.Snapshot, h *feedHealth, now int64) string {
	if s.Chain != h.Chain || len(s.Blocks) > ibc.MaxBlocks || len(s.Events) > ibc.MaxEvents {
		return "invalid"
	}
	if len(s.Blocks) == 0 {
		return "empty"
	}
	heights := map[int64]int64{}
	var prev ibc.Clock
	for _, b := range s.Blocks {
		if b.Height <= prev.Height || b.Seen < 1 || b.Seen < prev.Seen || b.Seen > now+2000 {
			return "invalid"
		}
		heights[b.Height] = b.Seen
		prev = b
	}
	if prev.Height < h.Height {
		return "stale"
	}
	for _, ev := range s.Events {
		if !a.known[ev.Src.Chain] || !a.known[ev.Dst.Chain] {
			// A remote end can be unmonitored. Its local event still has to be
			// part of this reader's validated clock.
			if ev.Seen <= 0 || heights[ev.Height] != ev.Seen {
				return "invalid"
			}
			continue
		}
		local := ev.Src.Chain
		switch ev.Kind {
		case ibc.Receive, ibc.WriteAck:
			local = ev.Dst.Chain
		case ibc.Send, ibc.Timeout, ibc.Acknowledge:
		default:
			return "invalid"
		}
		if ev.Seen <= 0 || heights[ev.Height] != ev.Seen || local != h.Chain || !a.valid(keyOf(ev.Src, ev.Dst, ev.Sequence)) {
			return "invalid"
		}
	}
	if a.discovery.clocks != nil {
		if a.discovery.clocks[s.Chain] == nil {
			a.restoreHeights(s)
			// Older portal versions advanced the cursor over a reader
			// restart. Recheck the short boundary once on startup.
			first := s.Blocks[0].Height
			if a.adapters[s.Chain] != nil && h.discoveryHealth.Height >= first && len(s.Blocks) < ibc.MaxBlocks && first > 33 {
				a.bridgeGap(s.Chain, first-33, first-1, now)
			}
		}
		a.discovery.clocks[s.Chain] = s.Blocks
	}
	h.Seen = prev.Seen
	h.Height = prev.Height
	h.Gaps = s.Gaps
	h.Rejected = s.Rejected
	h.Evicted = s.Evicted
	for _, ev := range s.Events {
		if ev.Seen <= now-retentionMS {
			continue
		}
		// Contract ports belong to port-aware discovery, even when an
		// observer now emits them as configured relay hints.
		if ev.Src.PortID() != "transfer" || ev.Dst.PortID() != "transfer" {
			if a.discovery.packets != nil && ev.Src.ValidPort() && ev.Dst.ValidPort() {
				a.pairedEvent(s.Chain, ev)
			}
			continue
		}
		k := keyOf(ev.Src, ev.Dst, ev.Sequence)
		if a.discovery.packets != nil && len(a.routes) > 0 && !a.routes[k.packetPath] {
			a.pairedEvent(s.Chain, ev)
		} else if a.valid(k) {
			a.record(ev, "")
		}
	}
	if now-prev.Seen > 30000 {
		return "stale"
	}
	return "fresh"
}
func (a *Analytics) poll(ctx context.Context, f Feed) {
	c := a.clients[f.Chain]
	if c == nil {
		return
	}
	var s ibc.Snapshot
	code := fetchJSON(ctx, c, f.Observations, &s)
	a.mu.Lock()
	h := a.health[f.Chain]
	ready := 0
	switch code {
	case 200:
		h.Status = a.ingest(s, &h, time.Now().UnixMilli())
	case 503:
		h.Status = "syncing"
	default:
		h.Status = "unavailable"
	}
	a.health[f.Chain] = h
	a.mu.Unlock()
	for _, target := range f.Races {
		var in raceInput
		if fetchJSON(ctx, c, target, &in) != 200 || in.Chain != f.Chain || in.Mode != "unsigned" || len(in.Rows) > 1024 {
			continue
		}
		a.mu.Lock()
		a.backfill(in)
		a.race(in)
		ready++
		a.mu.Unlock()
	}
	// Reuse the authenticated, validated snapshot and its local clocks. No
	// external fallback and no extra calls for already scanned heights.
	if adapter := a.adapters[f.Chain]; adapter != nil {
		h.discoveryHealth.Status = h.Status
		if h.Status == "fresh" {
			bounded, cancel := context.WithTimeout(ctx, 3*time.Second)
			adapter.read(bounded, s)
			cancel()
			batch := adapter.obs.Discovery(h.discoveryHealth.Height)
			a.mu.Lock()
			// Recover pauses in a bridge adapter from its committed results,
			// including after a reader reset that discarded local clocks.
			if h.discoveryHealth.Height > 0 && batch.Height > h.discoveryHealth.Height {
				prev := h.discoveryHealth.Height
				for _, c := range adapter.obs.Snapshot().Blocks {
					if c.Height <= prev {
						continue
					}
					a.bridgeGap(f.Chain, prev, c.Height-1, time.Now().UnixMilli())
					prev = c.Height
				}
			}
			h.discoveryHealth.Status = a.ingestDiscovery(batch, &h, time.Now().UnixMilli())
			if batch.Height == 0 {
				h.discoveryHealth.Status = "unavailable"
			}
			a.mu.Unlock()
		}
	}
	// Publish a completed poll together so readers never see partial results.
	a.mu.Lock()
	h.RaceReady = ready
	a.health[f.Chain] = h
	a.mu.Unlock()
}
func (a *Analytics) cleanup(now int64) {
	for k, v := range a.history {
		if v.Packet.latest() <= now-retentionMS {
			delete(a.history, k)
			a.dirty = true
		}
	}
	if len(a.history) > packetLimit {
		keys := make([]packetKey, 0, len(a.history))
		for k := range a.history {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool { return a.history[keys[i]].Packet.latest() < a.history[keys[j]].Packet.latest() })
		for _, k := range keys[:len(keys)-packetLimit] {
			a.dropped = max(a.dropped, a.history[k].Packet.latest())
			delete(a.history, k)
		}
		a.dirty = true
	}
}
func (a *Analytics) save() error {
	a.mu.Lock()
	a.cleanup(time.Now().UnixMilli())
	if !a.dirty || a.file == "" {
		a.mu.Unlock()
		return nil
	}
	state := portalState{Dropped: a.dropped, Networks: map[string]string{}}
	for _, f := range a.feeds {
		state.Networks[f.Chain] = f.Slug
	}
	for _, v := range a.history {
		state.History = append(state.History, v)
	}
	a.dirty = false
	a.mu.Unlock()
	f, e := os.CreateTemp(filepath.Dir(a.file), ".portal-*")
	if e != nil {
		return e
	}
	defer os.Remove(f.Name())
	e = json.NewEncoder(f).Encode(state)
	if e == nil {
		e = f.Sync()
	}
	closeErr := f.Close()
	if e != nil {
		return e
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(f.Name(), a.file)
}
func (a *Analytics) checkpoint() {
	e := a.save()
	a.mu.Lock()
	if e != nil {
		a.dirty = true
		if !a.storageError {
			log.Print("portal history persistence unavailable")
		}
	}
	a.storageError = e != nil
	a.mu.Unlock()
}
func (a *Analytics) Run(ctx context.Context) {
	var workers sync.WaitGroup
	for _, feed := range a.feeds {
		if feed.Observations == "" {
			continue
		}
		if feed.TLS != "" && strings.HasSuffix(feed.Observations, "/ibc/observations") {
			workers.Add(1)
			go func() { defer workers.Done(); a.enrich(ctx, feed) }()
			if feed.MemoRPC != "" {
				workers.Add(1)
				go func() { defer workers.Done(); a.collectMemos(ctx, feed) }()
			}
			if feed.ArchiveSigners {
				workers.Add(1)
				go func() { defer workers.Done(); a.recoverArchive(ctx, feed) }()
			}
			if feed.Mode == "embedded" {
				workers.Add(1)
				go func() {
					defer workers.Done()
					m := localDiscovery{rpc: strings.TrimSuffix(feed.Observations, "/ibc/observations"), client: a.clients[feed.Chain]}
					a.recoverLegacy(ctx, feed.Chain, &m)
				}()
			}
		}
		workers.Add(1)
		go func() {
			defer workers.Done()
			for ctx.Err() == nil {
				a.poll(ctx, feed)
				if !feed.BridgeResults {
					a.pollDiscovery(ctx, feed)
				}
				select {
				case <-time.After(4 * time.Second):
				case <-ctx.Done():
					return
				}
			}
		}()
	}
	tick := time.NewTicker(10 * time.Second)
	defer tick.Stop()
	discoveryTick := time.NewTicker(30 * time.Second)
	defer discoveryTick.Stop()
	for {
		select {
		case <-ctx.Done():
			workers.Wait()
			a.checkpointDiscovery()
			a.checkpoint()
			return
		case <-discoveryTick.C:
			a.checkpointDiscovery()
		case <-tick.C:
			a.checkpoint()
		}
	}
}
