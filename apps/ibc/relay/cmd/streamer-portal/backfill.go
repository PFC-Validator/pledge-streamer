package main

import "time"

// A retained, indexed winner can outlive the reader's event window. Use
// its commit estimate only for counting activity, never to time a leg.
// Caller holds the history lock. The normal race join attaches attribution.
func (a *Analytics) backfill(in raceInput) {
	now := time.Now().UnixMilli()
	for _, r := range in.Rows {
		w := r.Winner
		k := keyOf(r.Source, r.Destination, r.Sequence)
		if !a.valid(k) || !a.routes[k.packetPath] || w.Height <= 0 || w.CommitMS <= now-retentionMS || w.CommitMS > now || w.Index == nil || *w.Index < 0 || w.Gap != "" || !addressPattern.MatchString(w.Signer) {
			continue
		}
		v := a.history[k]
		p := &v.Packet
		if v.Conflict || p.Timeout != 0 {
			continue
		}
		switch {
		case r.Kind == "recv" && in.Chain == k.Destination && p.Recv == 0:
			p.Recv, p.RecvHeight, p.RecvEstimated = w.CommitMS, w.Height, true
		case r.Kind == "ack" && in.Chain == k.Source && p.Acknowledged == 0:
			p.Acknowledged, p.AckHeight, p.AckEstimated = w.CommitMS, w.Height, true
		default:
			continue
		}
		p.packetKey = k
		a.history[k] = v
		a.dirty = true
	}
}
