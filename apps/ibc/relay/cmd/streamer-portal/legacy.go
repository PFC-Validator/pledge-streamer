package main

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"log"
	"math"
	"sort"
	"strconv"
	"time"
)

// Legacy discovery checkpoints kept local times but no heights. Use retained
// clock pairs to locate a candidate, never to infer an event or signer.
// Only a successful message matching the entire leg can restore the height.
type clockPoint struct{ at, h int64 }
type legacyJob struct {
	at, guess int64
	period    float64
	keys      map[legKey]bool
}

func (a *Analytics) legacyJobs(chain string, now int64) []legacyJob {
	var points []clockPoint
	missing := map[int64]map[legKey]bool{}
	add := func(at, h int64) {
		if h > 0 && at > now-retentionMS && at <= now {
			points = append(points, clockPoint{at, h})
		}
	}
	a.mu.RLock()
	for _, c := range a.discovery.clocks[chain] {
		add(c.Seen, c.Height)
	}
	for _, v := range a.history {
		if v.Conflict {
			continue
		}
		p := v.Packet
		if p.Source == chain {
			add(p.Send, p.SendHeight)
			if !p.AckEstimated {
				add(p.Acknowledged, p.AckHeight)
			}
		}
		if p.Destination == chain {
			add(p.Written, p.WriteAckHeight)
			if !p.RecvEstimated {
				add(p.Recv, p.RecvHeight)
			}
		}
	}
	for path, rows := range a.discovery.packets {
		if path.Source != chain && path.Destination != chain {
			continue
		}
		for seq, t := range rows {
			at, h, kind := t.Recv, t.RecvHeight, ibc.Receive
			if path.Source == chain {
				at, h, kind = t.Ack, t.AckHeight, ibc.Acknowledge
			}
			if h != 0 {
				add(at, h)
				continue
			}
			if at <= now-retentionMS || at > now {
				continue
			}
			if missing[at] == nil {
				missing[at] = map[legKey]bool{}
			}
			missing[at][legKey{kind, path.SourcePort, path.SourceChannel, path.DestinationPort, path.DestinationChannel, strconv.FormatUint(seq, 10)}] = true
		}
	}
	a.mu.RUnlock()
	if len(points) < 2 || len(missing) == 0 {
		return nil
	}
	sort.Slice(points, func(i, j int) bool { return points[i].at < points[j].at })
	var jobs []legacyJob
	for at, keys := range missing {
		idx := sort.Search(len(points), func(i int) bool { return points[i].at >= at })
		// Widen the baseline for duplicate heights, skew or extrapolation.
		lo, hi := max(idx-1, 0), min(idx, len(points)-1)
		for points[hi].h-points[lo].h < 4 && (lo > 0 || hi < len(points)-1) {
			lo = max(0, lo-1)
			hi = min(len(points)-1, hi+1)
		}
		left, right := points[lo], points[hi]
		if right.h <= left.h || right.at <= left.at {
			continue
		}
		period := float64(right.at-left.at) / float64(right.h-left.h)
		if period < 50 || period > 60000 {
			continue
		}
		guess := left.h + int64(math.Round(float64(at-left.at)/period))
		if guess > 1 {
			jobs = append(jobs, legacyJob{at, guess, period, keys})
		}
	}
	sort.Slice(jobs, func(i, j int) bool { return jobs[i].at > jobs[j].at })
	return jobs
}

// Use only the authenticated reader's existing endpoints. Embedded clocks
// ordinarily observe H near the block time at H+1. Confirm packet identity
// independently even when the clocks happen to match exactly.
func (j legacyJob) locate(chain string, read func(string, int64) []byte) (int64, map[legKey]string) {
	match := func(h int64) (map[legKey]string, bool) {
		winners, ok := outcomeSigners(read("block_results", h), h)
		if !ok {
			return nil, false
		}
		exact := map[legKey]string{}
		for k := range j.keys {
			if winners[k] != "" {
				exact[k] = winners[k]
			}
		}
		return exact, true
	}
	h := j.guess
	tried := map[int64]bool{}
	var closest, distance int64
	var previous clockPoint
	for range 7 {
		if h <= 0 || tried[h] {
			break
		}
		tried[h] = true
		exact, ok := match(h)
		if !ok {
			return 0, nil
		}
		if len(exact) > 0 {
			return h, exact
		}
		var c struct {
			Signed struct {
				Header struct {
					Height json.Number
					Chain  string `json:"chain_id"`
					Time   time.Time
				} `json:"header"`
			} `json:"signed_header"`
		}
		if json.Unmarshal(read("commit", h+1), &c) != nil {
			return 0, nil
		}
		header := c.Signed.Header
		if header.Height.String() != strconv.FormatInt(h+1, 10) || header.Chain != chain || header.Time.IsZero() {
			return 0, nil
		}
		delta := j.at - header.Time.UnixMilli()
		if delta < -retentionMS || delta > retentionMS {
			return 0, nil
		}
		distanceNow := int64(math.Abs(float64(delta)))
		if closest == 0 || distanceNow < distance {
			closest, distance = h, distanceNow
		}
		// A short local sample can extrapolate poorly over a day. Refine the
		// slope from the actual headers before searching the nearest neighbours.
		period := j.period
		if previous.h != 0 && math.Abs(float64(previous.h-h)) >= 4 {
			measured := float64(header.Time.UnixMilli()-previous.at) / float64(h-previous.h)
			if measured >= 50 && measured <= 60000 {
				period = measured
			}
		}
		previous = clockPoint{header.Time.UnixMilli(), h}
		shift := int64(math.Round(float64(delta) / period))
		if shift == 0 || tried[h+shift] {
			shift = 1
			if delta < 0 {
				shift = -1
			}
			if tried[h+shift] {
				shift = -shift
			}
		}
		h += shift
	}
	// Local arrival times can be several blocks late. Clocks only pick
	// candidates. Never assign a signer from proximity.
	// Six blocks on a fast chain can cover less than one poll interval.
	// Allow up to eight seconds of delivery lag, capped at sixteen blocks.
	// A delayed arrival can only move the estimate forward.
	lookback := int64(6)
	if j.period >= 50 {
		lookback = max(lookback, min(16, int64(math.Ceil(8000/j.period))))
	}
	for radius := int64(1); radius <= lookback && closest > 0; radius++ {
		for _, candidate := range []int64{closest - radius, closest + radius} {
			if candidate <= 0 || tried[candidate] || (radius > 6 && candidate > closest) {
				continue
			}
			exact, _ := match(candidate)
			if len(exact) > 0 {
				return candidate, exact
			}
		}
	}
	return 0, nil
}

func (a *Analytics) recoverLegacy(ctx context.Context, chain string, m *localDiscovery) {
	for {
		a.mu.RLock()
		ready := a.health[chain].Status == "fresh" && len(a.discovery.clocks[chain]) > 0
		a.mu.RUnlock()
		if ready {
			break
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
	jobs := a.legacyJobs(chain, time.Now().UnixMilli())
	if len(jobs) == 0 {
		return
	}
	credited := 0
	// This finite migration has a separate low-rate budget. Live lookups
	// never wait for a historical RPC. Stop on cancellation.
	tick := time.NewTicker(300 * time.Millisecond)
	defer tick.Stop()
	read := func(method string, height int64) []byte {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
		c, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		return m.result(c, fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"%s","params":{"height":"%d"}}`, method, height))
	}
	for i, j := range jobs {
		if ctx.Err() != nil {
			return
		}
		if h, w := j.locate(chain, read); h > 0 {
			credited += a.creditAt(chain, h, w, j.at)
		} else {
			log.Printf("legacy discovery %s unresolved clock=%d guess=%d legs=%d", chain, j.at, j.guess, len(j.keys))
		}
		if (i+1)%50 == 0 || i == len(jobs)-1 {
			log.Printf("legacy discovery %s processed=%d/%d credited=%d", chain, i+1, len(jobs), credited)
		}
	}
}
