package relay

import (
	"bytes"
	"fmt"
	"net/http"
	"net/netip"
	"sort"
	"time"
)

func (c RaceConfig) address() string {
	if c.Listen == "" {
		return "127.0.0.1:8873"
	}
	return c.Listen
}
func (c RaceConfig) validAddress() bool {
	a, e := netip.ParseAddrPort(c.address())
	return e == nil && a.Addr() == netip.MustParseAddr("127.0.0.1") && a.Port() >= 1024 && a.String() == c.address()
}

// All values are gauges over the retained unsigned observation window.
// Never attach account, packet, transaction, error or URL labels.
func (l *raceLog) metrics(w http.ResponseWriter) {
	var b bytes.Buffer
	l.mu.Lock()
	rows := l.report().Rows
	now := time.Now().UnixMilli()
	for chain, h := range l.heads {
		age := now - l.observed[chain]
		up := 0
		if h > 0 && age >= -2000 && age < 30000 {
			up = 1
		}
		fmt.Fprintf(&b, "streamer_ibc_race_feed_fresh{worker=%q,chain=%q} %d\nstreamer_ibc_race_height{worker=%q,chain=%q} %d\n", l.chain, chain, up, l.chain, chain, h)
	}
	l.mu.Unlock()
	for _, kind := range []string{"recv", "ack"} {
		var samples []int64
		failed, observed, total, verified := 0, 0, 0, 0
		for _, r := range rows {
			if r.Kind != kind {
				continue
			}
			total++
			if r.Status == "verified" {
				verified++
			}
			if r.Status == "failed" {
				failed++
			}
			if r.Winner.Height > 0 && r.Winner.Signer != "" && r.Winner.Gap == "" {
				observed++
			}
			if r.Status == "simulated" && r.ProofMS > 0 && r.ReadyMS >= r.ProofMS {
				samples = append(samples, r.ReadyMS-r.ProofMS)
			}
		}
		labels := fmt.Sprintf("worker=%q,leg=%q", l.chain, kind)
		fmt.Fprintf(&b, "streamer_ibc_race_window_verified_only{%s} %d\n", labels, verified)
		fmt.Fprintf(&b, "streamer_ibc_race_window_rows{%s} %d\nstreamer_ibc_race_window_failed{%s} %d\nstreamer_ibc_race_window_signer_observed{%s} %d\nstreamer_ibc_race_window_samples{%s} %d\n", labels, total, labels, failed, labels, observed, labels, len(samples))
		if n := len(samples); n > 0 {
			sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
			fmt.Fprintf(&b, "streamer_ibc_race_proof_to_simulation_p95_seconds{%s} %.3f\n", labels, float64(samples[(95*n-1)/100])/1000)
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write(b.Bytes())
}
