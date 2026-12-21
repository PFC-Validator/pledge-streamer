package main

import (
	"context"
	"fmt"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Cumulative work since portal start. Reader calls and public block fetches
// are distinct so a history repair can be distinguished from normal traffic.
type memoTotals struct {
	ArchiveAnchors  int64 `json:"archive_anchors,omitempty"`
	ArchivePages    int64 `json:"archive_pages,omitempty"`
	ArchiveBlocks   int64 `json:"archive_blocks,omitempty"`
	ArchiveFailures int64 `json:"archive_failures,omitempty"`
	ArchiveSigners  int64 `json:"archive_signers,omitempty"`
	ArchiveLabels   int64 `json:"archive_labels,omitempty"`
	Headers         int64 `json:"headers"`
	Results         int64 `json:"results"`
	Blocks          int64 `json:"blocks"`
	Matched         int64 `json:"matched"`
	Failures        int64 `json:"failures"`
}
type memoTarget struct {
	path     discoveredPath
	passive  bool
	leg      legKey
	signer   string
	position int // 1-based. Zero is a legacy leg with no retained tx index.
}
type memoJob struct {
	height  int64
	targets []memoTarget
}

func (a *Analytics) memoJobs(f Feed, retries map[int64]retry, now time.Time) []memoJob {
	a.mu.RLock()
	defer a.mu.RUnlock()
	h := a.health[f.Chain]
	if h.Status != "fresh" || now.UnixMilli()-h.Seen > 30000 {
		return nil
	}
	pending := map[int64][]memoTarget{}
	add := func(p discoveredPath, passive bool, seq, kind string, at, height int64, signer, text, evidence string, pos int) {
		if height <= 0 || height > h.Height || at <= now.UnixMilli()-retentionMS || signer == "" || signer == "!" || text != "" || evidence != "" {
			return
		}
		if f.Mode == "verified external" && h.Height-height >= ibc.MaxBlocks {
			return
		}
		k := legKey{kind, p.SourcePort, p.SourceChannel, p.DestinationPort, p.DestinationChannel, seq}
		pending[height] = append(pending[height], memoTarget{p, passive, k, signer, pos})
	}
	a.visitLegsLocked(f.Chain, add)
	for height := range retries {
		if pending[height] == nil {
			delete(retries, height)
		}
	}
	var jobs []memoJob
	for height, targets := range pending {
		if !now.Before(retries[height].until) {
			jobs = append(jobs, memoJob{height, targets})
		}
	}
	sort.Slice(jobs, func(i, j int) bool { return jobs[i].height > jobs[j].height })
	return jobs[:min(len(jobs), 12)]
}

// Recheck the live row after I/O. A conflicting signer, retired row or
// concurrent verified race result always takes priority over backfill.
func (a *Analytics) storeLabel(height int64, t memoTarget, text, state string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	valid := func(h int64, s, old, ev string) bool { return h == height && s == t.signer && old == "" && ev == "" }
	if t.passive {
		seq, err := strconv.ParseUint(t.leg.Sequence, 10, 64)
		if err != nil {
			return false
		}
		rows := a.discovery.packets[t.path]
		v, ok := rows[seq]
		if !ok {
			return false
		}
		if t.leg.Kind == ibc.Receive {
			if !valid(v.RecvHeight, v.RecvSigner, v.RecvMemo, v.RecvEvidence) {
				return false
			}
			v.RecvMemo, v.RecvEvidence = text, state
		} else {
			if !valid(v.AckHeight, v.AckSigner, v.AckMemo, v.AckEvidence) {
				return false
			}
			v.AckMemo, v.AckEvidence = text, state
		}
		rows[seq] = v
		a.discovery.dirty = true
	} else {
		k := packetKey{t.path.packetPath, t.leg.Sequence}
		v, ok := a.history[k]
		if !ok || v.Conflict {
			return false
		}
		q := &v.Packet
		if t.leg.Kind == ibc.Receive {
			if !valid(q.RecvHeight, q.RecvSigner, q.RecvMemo, q.RecvEvidence) {
				return false
			}
			q.RecvMemo, q.RecvEvidence, q.RecvSample = text, state, ""
		} else {
			if !valid(q.AckHeight, q.AckSigner, q.AckMemo, q.AckEvidence) {
				return false
			}
			q.AckMemo, q.AckEvidence, q.AckSample = text, state, ""
		}
		a.history[k] = v
		a.dirty = true
	}
	return true
}

func (a *Analytics) fetchLabels(ctx context.Context, m *memoReader, job memoJob) (stats memoTotals) {
	stats.Headers++
	txs, verified := m.transactions(ctx, job.height)
	if !verified {
		return
	}
	var positions map[legKey]int
	var winners map[legKey]string
	budget := 8 << 20
	for _, t := range job.targets {
		if ctx.Err() != nil {
			break
		}
		pos := t.position
		if pos == 0 {
			if positions == nil {
				stats.Results++
				positions = map[legKey]int{}
				local := localDiscovery{rpc: m.local, client: m.localClient}
				raw := local.result(ctx, fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"block_results","params":{"height":"%d"}}`, job.height))
				winners, _ = indexedOutcomes(raw, job.height, positions)
			}
			if winners[t.leg] != t.signer {
				continue
			}
			pos = positions[t.leg]
		}
		if pos <= 0 || pos > len(txs) {
			continue
		}
		tx := txs[pos-1]
		budget -= len(tx)
		if budget < 0 {
			break
		}
		kind := "recv"
		if t.leg.Kind == ibc.Acknowledge {
			kind = "ack"
		}
		k := memoKey{job.height, pos - 1, kind, t.signer, t.leg.SC, t.leg.DC, t.leg.Sequence}
		text, state := verifiedLabel(tx, k, t.leg.SP, t.leg.DP)
		if state != "" && a.storeLabel(job.height, t, text, state) {
			stats.Matched++
		}
	}
	return
}

func (a *Analytics) collectMemos(ctx context.Context, f Feed) {
	// Never send the bridge's client certificate to a public provider.
	public, _ := feedClient(Feed{})
	defer public.CloseIdleConnections()
	m, err := newMemoReader(Bridge{Chain: f.Chain, RPC: strings.TrimSuffix(f.Observations, "/ibc/observations"), ExecutionRPC: f.MemoRPC}, public)
	if err != nil {
		return
	}
	m.localClient = a.clients[f.Chain]
	retries := map[int64]retry{}
	tick := time.NewTicker(400 * time.Millisecond)
	defer tick.Stop()
	for ctx.Err() == nil {
		jobs := a.memoJobs(f, retries, time.Now())
		if len(jobs) == 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(4 * time.Second):
			}
			continue
		}
		// At most two in flight per chain and six across the portal. Finish each
		// small batch before looking for newer observations or retrying gaps.
		type result struct {
			job   memoJob
			stats memoTotals
		}
		done := make(chan result, 2)
		wait := func() {
			r := <-done
			a.mu.Lock()
			s := a.memoStats[f.Chain]
			s.Headers += r.stats.Headers
			s.Blocks += r.stats.Blocks
			s.Results += r.stats.Results
			s.Matched += r.stats.Matched
			if r.stats.Matched < int64(len(r.job.targets)) {
				s.Failures++
				prev := retries[r.job.height]
				delays := [...]time.Duration{time.Minute, 10 * time.Minute, time.Hour, 12 * time.Hour}
				retries[r.job.height] = retry{time.Now().Add(delays[min(prev.count, len(delays)-1)]), prev.count + 1}
			}
			a.memoStats[f.Chain] = s
			a.mu.Unlock()
		}
		running := 0
		for _, job := range jobs {
			if running == 2 {
				wait()
				running--
			}
			select {
			case <-ctx.Done():
			case <-tick.C:
			}
			if ctx.Err() != nil {
				break
			}
			select {
			case <-ctx.Done():
				continue
			case a.memoSlots <- struct{}{}:
			}
			running++
			go func() {
				defer func() { <-a.memoSlots }()
				q, cancel := context.WithTimeout(ctx, 6*time.Second)
				defer cancel()
				reader := memoReader{chain: m.chain, local: m.local, blocks: m.blocks, client: m.client, localClient: m.localClient}
				var blocks int64
				reader.onBlock = func() { blocks++ }
				stats := a.fetchLabels(q, &reader, job)
				stats.Blocks = blocks
				done <- result{job, stats}
			}()
		}
		for ; running > 0; running-- {
			wait()
		}
	}
}

// Caller holds at least the read lock. Share direction, route and conflict
// filtering between live attribution and historical recovery.
func (a *Analytics) visitLegsLocked(chain string, add func(discoveredPath, bool, string, string, int64, int64, string, string, string, int)) {
	for k, v := range a.history {
		if v.Conflict || !a.routes[k.packetPath] {
			continue
		}
		p := discoveredPath{k.packetPath, "transfer", "transfer"}
		q := v.Packet
		if p.Destination == chain {
			add(p, false, k.Sequence, ibc.Receive, q.Recv, q.RecvHeight, q.RecvSigner, q.RecvMemo, q.RecvEvidence, q.RecvPosition)
		}
		if p.Source == chain {
			add(p, false, k.Sequence, ibc.Acknowledge, q.Acknowledged, q.AckHeight, q.AckSigner, q.AckMemo, q.AckEvidence, q.AckPosition)
		}
	}
	for p, rows := range a.discovery.packets {
		if p.Source != chain && p.Destination != chain {
			continue
		}
		for seq, t := range rows {
			if p.Destination == chain {
				add(p, true, strconv.FormatUint(seq, 10), ibc.Receive, t.Recv, t.RecvHeight, t.RecvSigner, t.RecvMemo, t.RecvEvidence, t.RecvPosition)
			}
			if p.Source == chain {
				add(p, true, strconv.FormatUint(seq, 10), ibc.Acknowledge, t.Ack, t.AckHeight, t.AckSigner, t.AckMemo, t.AckEvidence, t.AckPosition)
			}
		}
	}
}
