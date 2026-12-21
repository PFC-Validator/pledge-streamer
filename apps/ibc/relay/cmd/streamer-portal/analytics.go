package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Durations are differences between reader observation clocks, never relay
// broadcast times. Null distinguishes incomplete or skewed clocks from zero.
type packetPath struct {
	Source             string `json:"source"`
	Destination        string `json:"destination"`
	SourceChannel      string `json:"source_channel"`
	DestinationChannel string `json:"destination_channel"`
}
type packetKey struct {
	packetPath
	Sequence string `json:"sequence"`
}
type packet struct {
	RecvPosition int    `json:"recv_position,omitempty"`
	AckPosition  int    `json:"ack_position,omitempty"`
	RecvEvidence string `json:"recv_memo_evidence,omitempty"`
	AckEvidence  string `json:"ack_memo_evidence,omitempty"`
	packetKey
	SendHeight     int64  `json:"send_height"`
	RecvHeight     int64  `json:"recv_height"`
	WriteAckHeight int64  `json:"write_ack_height"`
	AckHeight      int64  `json:"ack_height"`
	Send           int64  `json:"send_ms"`
	Recv           int64  `json:"recv_ms"`
	Written        int64  `json:"write_ack_ms"`
	Acknowledged   int64  `json:"ack_ms"`
	Timeout        int64  `json:"timeout_ms"`
	Result         string `json:"ack_result"`
	RecvEstimated  bool   `json:"recv_estimated,omitempty"`
	AckEstimated   bool   `json:"ack_estimated,omitempty"`
	RecvSample     string `json:"recv_rpc_sample,omitempty"`
	AckSample      string `json:"ack_rpc_sample,omitempty"`
	RecvMemo       string `json:"recv_memo"`
	AckMemo        string `json:"ack_memo"`
	RecvSigner     string `json:"recv_signer"`
	AckSigner      string `json:"ack_signer"`
	Receive        *int64 `json:"receive"`
	Ack            *int64 `json:"ack"`
	Roundtrip      *int64 `json:"roundtrip"`
}

func (p packet) latest() int64 { return max(p.Send, p.Recv, p.Written, p.Acknowledged, p.Timeout) }
func elapsed(from, to int64) *int64 {
	if from <= 0 || to < from {
		return nil
	}
	d := to - from
	return &d
}
func (p *packet) measure() {
	p.Receive = elapsed(p.Send, p.Recv)
	p.Ack = elapsed(p.Written, p.Acknowledged)
	p.Roundtrip = elapsed(p.Send, p.Acknowledged)
	if p.RecvEstimated {
		p.Receive = nil
	}
	if p.AckEstimated {
		p.Ack, p.Roundtrip = nil, nil
	}
}

type legStats struct {
	Count   int      `json:"count"`
	Samples int      `json:"samples"`
	Mean    *float64 `json:"mean_ms"`
	P50     *int64   `json:"p50_ms"`
	P95     *int64   `json:"p95_ms"`
	values  []int64
}

func (l *legStats) add(ms *int64) {
	l.Count++
	if ms != nil {
		l.values = append(l.values, *ms)
	}
}
func (l *legStats) finish() {
	n := len(l.values)
	if n == 0 {
		return
	}
	sort.Slice(l.values, func(i, j int) bool { return l.values[i] < l.values[j] })
	l.Samples = n
	var total float64
	for _, v := range l.values {
		total += float64(v)
	}
	mean := total / float64(n)
	l.Mean = &mean
	q50, q95 := l.values[(n-1)/2], l.values[(95*n-1)/100]
	l.P50, l.P95 = &q50, &q95
	l.values = nil
}

type stats struct {
	Sent      int      `json:"sent"`
	Timeouts  int      `json:"timeouts"`
	Receive   legStats `json:"receive"`
	Ack       legStats `json:"ack"`
	Roundtrip legStats `json:"roundtrip"`
}

func (s *stats) finish() { s.Receive.finish(); s.Ack.finish(); s.Roundtrip.finish() }

const bucketCount = 24

type statsPoint struct {
	At int64 `json:"at_ms"`
	stats
}
type rollup struct {
	stats
	Series []statsPoint `json:"series"`
}

func (r *rollup) init(begin, width int64) {
	r.Series = make([]statsPoint, bucketCount)
	for i := range r.Series {
		r.Series[i].At = begin + int64(i)*width
	}
}
func (r *rollup) finish() {
	r.stats.finish()
	for i := range r.Series {
		r.Series[i].finish()
	}
}

type signerScore struct {
	Chain  string `json:"chain"`
	Signer string `json:"signer"`
	stats
}
type signerIndex map[string]*signerScore

func (s signerIndex) add(chain, signer string, ack bool, value *int64) {
	if signer == "" {
		return
	}
	k := chain + "/" + signer
	if s[k] == nil {
		s[k] = &signerScore{Chain: chain, Signer: signer}
	}
	if ack {
		s[k].Ack.add(value)
	} else {
		s[k].Receive.add(value)
	}
}
func (s signerIndex) list() []*signerScore {
	rows := make([]*signerScore, 0, len(s))
	for _, v := range s {
		v.finish()
		rows = append(rows, v)
	}
	sort.Slice(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		if d := a.Receive.Count + a.Ack.Count - b.Receive.Count - b.Ack.Count; d != 0 {
			return d > 0
		}
		return a.Chain+"/"+a.Signer < b.Chain+"/"+b.Signer
	})
	return rows
}

type pathScore struct {
	Coverage        string `json:"coverage"`
	SourcePort      string `json:"source_port"`
	DestinationPort string `json:"destination_port"`
	LastSeen        int64  `json:"last_seen_ms"`
	PacketCount     int    `json:"packet_count"`
	attribution
	packetPath
	rollup
	Relayers []*signerScore `json:"relayers"`
	signers  signerIndex
}
type chainScore struct {
	Operations    operationStats `json:"operations"`
	Market        softwareTotals `json:"market"`
	Contracts     softwareTotals `json:"contracts"`
	Transfers     softwareTotals `json:"transfers"`
	MissingHeight int            `json:"legs_without_height"`
	attribution
	Relayers []*signerScore `json:"relayers"`
	signers  signerIndex
	Chain    string `json:"chain"`
	rollup
}
type analyticsReport struct {
	Comparison         *relayComparison   `json:"relay_comparison,omitempty"`
	Discovered         []*discoveredScore `json:"discovered"`
	DiscoveryTruncated bool               `json:"discovery_truncated"`
	attribution
	Generated    int64          `json:"generated_ms"`
	Window       int64          `json:"window_ms"`
	Feeds        []feedHealth   `json:"feeds"`
	Total        stats          `json:"total"`
	Chains       []*chainScore  `json:"chains"`
	Paths        []*pathScore   `json:"paths"`
	Relayers     []*signerScore `json:"relayers"`
	Packets      []packet       `json:"packets"`
	PacketCount  int            `json:"packet_count"`
	Series       []statsPoint   `json:"series"`
	Truncated    bool           `json:"truncated"`
	StorageError bool           `json:"storage_error"`
}

func (a *Analytics) report(now, window int64, source, destination string) analyticsReport {
	begin := now - window
	width := window / bucketCount
	report := analyticsReport{Generated: now, Window: window, Packets: []packet{}, Paths: []*pathScore{}, Chains: []*chainScore{}, Feeds: []feedHealth{}}
	if source == "" && destination == "" {
		report.Comparison = a.comparison()
	}
	var total rollup
	total.init(begin, width)
	chains := map[string]*chainScore{}
	paths := map[packetPath]*pathScore{}
	signers := signerIndex{}
	a.mu.RLock()
	report.Truncated = a.dropped >= begin && a.dropped > 0
	report.StorageError = a.storageError || a.discovery.storageError
	for _, f := range a.feeds {
		h := a.health[f.Chain]
		if !a.demo && h.Status == "fresh" && now-h.Seen > 30000 {
			h.Status = "stale"
		}
		if !a.demo && h.discoveryHealth.Status == "fresh" && now-h.discoveryHealth.Seen > 30000 {
			h.discoveryHealth.Status = "stale"
		}
		h.RepairPending = len(a.discovery.repairs[f.Chain])
		if h.RepairPending > 0 {
			report.DiscoveryTruncated = true
		}
		if f.MemoRPC != "" {
			m := a.memoStats[f.Chain]
			h.Memo = &m
		}
		report.Feeds = append(report.Feeds, h)
		row := &chainScore{Market: softwareTotals{}, Contracts: softwareTotals{}, Transfers: softwareTotals{}, Chain: f.Chain, signers: signerIndex{}}
		row.init(begin, width)
		chains[f.Chain] = row
		report.Chains = append(report.Chains, row)
	}
	a.discovered(&report, begin, now, source, destination, chains, width, signers)
	for key := range a.routes {
		if source != "" && key.Source != source || destination != "" && key.Destination != destination {
			continue
		}
		path := &pathScore{packetPath: key, signers: signerIndex{}}
		path.init(begin, width)
		paths[key] = path
		report.Paths = append(report.Paths, path)
	}
	for _, entry := range a.history {
		if entry.Conflict || len(a.routes) > 0 && !a.routes[entry.Packet.packetPath] {
			continue
		}
		p := entry.Packet
		if p.RecvSigner == "!" {
			p.RecvSigner, p.RecvMemo = "", ""
		}
		if p.AckSigner == "!" {
			p.AckSigner, p.AckMemo = "", ""
		}
		if source != "" && p.Source != source || destination != "" && p.Destination != destination {
			continue
		}
		if p.latest() <= begin || p.latest() > now {
			continue
		}
		p.measure()
		report.Packets = append(report.Packets, p)
	}
	a.mu.RUnlock()
	for _, p := range report.Packets {
		path := paths[p.packetPath]
		if path == nil {
			path = &pathScore{packetPath: p.packetPath, signers: signerIndex{}}
			path.init(begin, width)
			paths[p.packetPath] = path
			report.Paths = append(report.Paths, path)
		}
		path.PacketCount++
		path.LastSeen = max(path.LastSeen, p.latest())
		// Count each operation at its own completion time, keeping earlier events
		// as context across bucket or window boundaries. Never average percentiles.
		record := func(at int64, chain string, add func(*stats)) {
			if at <= begin || at <= 0 || at > now {
				return
			}
			i := (at - begin - 1) / width
			for _, r := range []*rollup{&total, &path.rollup, &chains[chain].rollup} {
				add(&r.stats)
				add(&r.Series[i].stats)
			}
		}
		record(p.Send, p.Source, func(s *stats) { s.Sent++ })
		if p.Timeout > begin && p.Timeout > 0 && p.Timeout <= now {
			chains[p.Source].Operations.TimeoutAge.add(elapsed(p.Send, p.Timeout))
		}
		record(p.Timeout, p.Source, func(s *stats) { s.Timeouts++ })
		record(p.Recv, p.Destination, func(s *stats) { s.Receive.add(p.Receive) })
		record(p.Acknowledged, p.Source, func(s *stats) {
			s.Ack.add(p.Ack)
			if p.Send > 0 {
				s.Roundtrip.add(p.Roundtrip)
			}
		})
		credit := func(at int64, chain, signer, memo, sample, evidence string, ack bool, value *int64) {
			if at <= begin || at <= 0 || at > now {
				return
			}
			if signer == "" {
				chains[chain].Market.add("Unknown", ack, value)
				chains[chain].Transfers.add("Unknown", ack, value)
				report.Comparison.add(p.packetPath, chain, "Unknown", ack, value, at)
				return
			}
			signers.add(chain, signer, ack, value)
			path.signers.add(chain, signer, ack, value)
			chains[chain].signers.add(chain, signer, ack, value)
			software := a.creditLeg(discoveredPath{packetPath: p.packetPath}, chain, signer, memo, sample, evidence, ack, value, &report.attribution, &path.attribution, &chains[chain].attribution)
			if ack {
				chains[chain].Operations.index(p.AckHeight, p.AckPosition, software)
			} else {
				chains[chain].Operations.index(p.RecvHeight, p.RecvPosition, software)
			}
			chains[chain].Market.add(software, ack, value)
			chains[chain].Transfers.add(software, ack, value)
			report.Comparison.add(p.packetPath, chain, software, ack, value, at)
		}
		credit(p.Recv, p.Destination, p.RecvSigner, p.RecvMemo, p.RecvSample, p.RecvEvidence, false, p.Receive)
		credit(p.Acknowledged, p.Source, p.AckSigner, p.AckMemo, p.AckSample, p.AckEvidence, true, p.Ack)
	}
	report.Comparison.finish()
	total.finish()
	report.Total = total.stats
	report.Series = total.Series
	for _, row := range report.Chains {
		row.Operations.finish()
		row.Market.finish()
		row.Transfers.finish()
		row.Contracts.finish()
		row.Relayers = row.signers.list()
		row.finish()
		row.attribution.finalize()
	}
	for _, row := range report.Paths {
		row.Coverage, row.SourcePort, row.DestinationPort = "full", "transfer", "transfer"
		row.finish()
		row.attribution.finalize()
		row.Relayers = row.signers.list()
	}
	report.Relayers = signers.list()
	report.attribution.finalize()
	sort.Slice(report.Paths, func(i, j int) bool {
		return fmt.Sprint(report.Paths[i].packetPath) < fmt.Sprint(report.Paths[j].packetPath)
	})
	sort.Slice(report.Packets, func(i, j int) bool {
		p, q := report.Packets[i], report.Packets[j]
		if p.latest() != q.latest() {
			return p.latest() > q.latest()
		}
		return fmt.Sprint(p.packetKey) < fmt.Sprint(q.packetKey)
	})
	report.PacketCount = len(report.Packets)
	if report.PacketCount > 500 {
		report.Packets = report.Packets[:500]
	}
	return report
}
func (a *Analytics) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" && r.Method != "HEAD" {
		http.Error(w, "read only", 405)
		return
	}
	if r.URL.Path != "/api/stats" && r.URL.Path != "/metrics" {
		http.NotFound(w, r)
		return
	}
	q := r.URL.Query()
	window := map[string]int64{"": 24, "1h": 1, "6h": 6, "24h": 24, "7d": 168}[q.Get("window")]
	src, dst := q.Get("source"), q.Get("destination")
	if window == 0 || src != "" && (!a.known[src] || src == dst) || dst != "" && !a.known[dst] {
		http.Error(w, "invalid window or path", 400)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	if r.URL.Path == "/metrics" {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	} else {
		w.Header().Set("Content-Type", "application/json")
	}
	_, _ = w.Write(a.render(r.URL.Path, window, src, dst))
}

type renderedReport struct {
	expires time.Time
	data    []byte
}

// Bound duplicate work and memory use when several browser tabs refresh.
func (a *Analytics) render(path string, hours int64, src, dst string) []byte {
	a.renderMu.Lock()
	defer a.renderMu.Unlock()
	now := time.Now()
	key := fmt.Sprintf("%s/%d/%s/%s", path, hours, src, dst)
	if c, ok := a.cached[key]; ok && now.Before(c.expires) {
		return c.data
	}
	if a.cached == nil || len(a.cached) >= 16 {
		a.cached = map[string]renderedReport{}
	}
	report := a.report(now.UnixMilli(), hours*3600000, src, dst)
	var data []byte
	if path == "/metrics" {
		data = report.metrics()
	} else {
		data, _ = json.Marshal(report)
	}
	if len(data) < 6<<20 {
		a.cached[key] = renderedReport{now.Add(3 * time.Second), data}
	}
	return data
}
func (r analyticsReport) metrics() []byte {
	var b bytes.Buffer
	for _, f := range r.Feeds {
		if m := f.Memo; m != nil {
			if m.ArchiveAnchors > 0 {
				fmt.Fprintf(&b, "streamer_portal_archive_anchors_total{chain=%q} %d\nstreamer_portal_archive_pages_total{chain=%q} %d\nstreamer_portal_archive_blocks_total{chain=%q} %d\nstreamer_portal_archive_failures_total{chain=%q} %d\nstreamer_portal_archive_signers_total{chain=%q} %d\nstreamer_portal_archive_labels_total{chain=%q} %d\n", f.Chain, m.ArchiveAnchors, f.Chain, m.ArchivePages, f.Chain, m.ArchiveBlocks, f.Chain, m.ArchiveFailures, f.Chain, m.ArchiveSigners, f.Chain, m.ArchiveLabels)
			}
			fmt.Fprintf(&b, "streamer_portal_memo_headers_total{chain=%q} %d\nstreamer_portal_memo_results_total{chain=%q} %d\nstreamer_portal_memo_blocks_total{chain=%q} %d\nstreamer_portal_memo_matched_legs_total{chain=%q} %d\nstreamer_portal_memo_failures_total{chain=%q} %d\n", f.Chain, m.Headers, f.Chain, m.Results, f.Chain, m.Blocks, f.Chain, m.Matched, f.Chain, m.Failures)
		}
		up := 0
		fresh := 0
		if f.discoveryHealth.Status == "fresh" {
			fresh = 1
		}
		fmt.Fprintf(&b, "streamer_portal_discovery_fresh{chain=%q} %d\nstreamer_portal_discovery_height{chain=%q} %d\nstreamer_portal_discovery_gaps{chain=%q} %d\n", f.Chain, fresh, f.Chain, f.discoveryHealth.Height, f.Chain, f.discoveryHealth.Gaps)
		if f.Status == "fresh" {
			up = 1
		}
		fmt.Fprintf(&b, "streamer_portal_feed_fresh{chain=%q} %d\nstreamer_portal_feed_height{chain=%q} %d\n", f.Chain, up, f.Chain, f.Height)
	}
	export := func(labels string, s stats) {
		for _, l := range []struct {
			name string
			leg  legStats
		}{{"receive", s.Receive}, {"ack", s.Ack}, {"roundtrip", s.Roundtrip}} {
			labels := labels + ",leg=" + strconv.Quote(l.name)
			fmt.Fprintf(&b, "streamer_portal_window_packets{%s} %d\nstreamer_portal_window_samples{%s} %d\n", labels, l.leg.Count, labels, l.leg.Samples)
			if l.leg.P95 != nil {
				fmt.Fprintf(&b, "streamer_portal_window_p95_seconds{%s} %.3f\n", labels, float64(*l.leg.P95)/1000)
			}
		}
	}
	for _, c := range r.Chains {
		b.WriteString(c.Operations.metrics(c.Chain))
		var recv, ack int
		for _, row := range c.Relayers {
			recv += row.Receive.Count
			ack += row.Ack.Count
		}
		fmt.Fprintf(&b, "streamer_portal_identified_legs{chain=%q,leg=\"receive\"} %d\nstreamer_portal_identified_legs{chain=%q,leg=\"ack\"} %d\n", c.Chain, recv, c.Chain, ack)
		export(fmt.Sprintf("chain=%q,scope=\"chain\"", c.Chain), c.stats)
	}
	for _, p := range r.Paths {
		export(fmt.Sprintf("source=%q,destination=%q,source_channel=%q,destination_channel=%q,scope=\"path\"", p.Source, p.Destination, p.SourceChannel, p.DestinationChannel), p.stats)
	}
	return b.Bytes()
}

func (a *Analytics) creditLeg(path discoveredPath, chain, signer, memo, sample, evidence string, ack bool, value *int64, boards ...*attribution) string {
	key, software, generic := classifyMemo(chain, signer, memo)
	for _, board := range boards {
		board.creditOperator(a.owners, walletID{chain, signer}, ack, value)
		board.creditRoute(path, walletID{chain, signer}, key, software, generic, ack, value)
		sw := board.bySoftware[software]
		sw.observeMemo(memo, sample, chain)
		if software == "Unknown" {
			switch {
			case strings.TrimSpace(memo) != "":
				sw.Unrecognised++
			case evidence == "empty":
				sw.Empty++
			case evidence == "excluded":
				sw.Excluded++
			default:
				sw.Missing++
			}
		} else if evidence == "verified" {
			sw.Recovered++
		}
	}
	return software
}
