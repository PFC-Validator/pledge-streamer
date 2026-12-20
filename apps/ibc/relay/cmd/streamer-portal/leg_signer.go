package main

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Purposefully exclude packet data, accounts involved in the transfer,
// transaction memo and fee payer. Match the SDK message in the same tx.
type legKey struct{ Kind, SP, SC, DP, DC, Sequence string }
type outcomeEvent struct {
	Type       string
	Attributes []struct{ Key, Value string }
}

func (e outcomeEvent) fields() map[string]string {
	a := map[string]string{}
	for _, v := range e.Attributes {
		switch v.Key {
		case "msg_index", "action", "sender", "packet_src_port", "packet_src_channel", "packet_dst_port", "packet_dst_channel", "packet_sequence":
			if _, ok := a[v.Key]; ok {
				return nil
			}
			a[v.Key] = v.Value
		}
	}
	return a
}

func outcomeSigners(raw []byte, h int64) (map[legKey]string, bool) {
	return indexedOutcomes(raw, h, nil)
}
func indexedOutcomes(raw []byte, h int64, positions map[legKey]int) (map[legKey]string, bool) {
	var b struct {
		Height json.Number
		Txs    []struct {
			Code   json.Number
			Events []outcomeEvent
		} `json:"txs_results"`
	}
	if json.Unmarshal(raw, &b) != nil || b.Height.String() != strconv.FormatInt(h, 10) {
		return nil, false
	}
	winners := map[legKey]string{}
	for txIndex, tx := range b.Txs {
		if tx.Code != "" && tx.Code != "0" {
			continue
		}
		type action struct{ index, kind string }
		senders := map[action]string{}
		for _, ev := range tx.Events {
			if ev.Type != "message" {
				continue
			}
			a := ev.fields()
			var kind string
			switch a["action"] {
			case "/ibc.core.channel.v1.MsgRecvPacket":
				kind = ibc.Receive
			case "/ibc.core.channel.v1.MsgAcknowledgement":
				kind = ibc.Acknowledge
			default:
				continue
			}
			i := a["msg_index"]
			if _, err := strconv.ParseUint(i, 10, 32); err != nil {
				continue
			}
			key := action{i, kind}
			if _, dup := senders[key]; dup || !addressPattern.MatchString(a["sender"]) {
				senders[key] = ""
			} else {
				senders[key] = a["sender"]
			}
		}
		for _, ev := range tx.Events {
			if ev.Type != ibc.Receive && ev.Type != ibc.Acknowledge {
				continue
			}
			a := ev.fields()
			k := legKey{ev.Type, a["packet_src_port"], a["packet_src_channel"], a["packet_dst_port"], a["packet_dst_channel"], a["packet_sequence"]}
			if _, dup := winners[k]; dup {
				winners[k] = ""
				continue
			}
			winners[k] = senders[action{a["msg_index"], ev.Type}]
			if positions != nil {
				positions[k] = txIndex + 1
			}
		}
	}
	return winners, true
}

type blockWork struct {
	height       int64
	repairAt     int64
	missingClock bool
	latest       int64
}
type retry struct {
	until time.Time
	count int
}

// Use only the reader's existing fixed mTLS block_results method. Bounded
// backfill is independent of polling, UI requests, and signing.
func (a *Analytics) work(chain string, attempts map[int64]retry, now time.Time) []blockWork {
	a.mu.RLock()
	defer a.mu.RUnlock()
	h := a.health[chain]
	if h.Status != "fresh" {
		return nil
	}
	pending := map[int64]blockWork{}
	add := func(height, at int64, signer string, repair bool) {
		if height <= 0 || height > h.Height || (at != missingClock && at <= now.UnixMilli()-retentionMS) || signer != "" {
			return
		}
		// External result roots are retained for MaxBlocks, including H+1.
		if h.Mode == "verified external" && h.Height-height >= ibc.MaxBlocks {
			return
		}
		b := pending[height]
		b.height = height
		b.latest = max(at, b.latest)
		if repair {
			b.repairAt = at
			b.missingClock = at == missingClock
		}
		pending[height] = b
	}
	for k, v := range a.history {
		if v.Conflict || !a.routes[k.packetPath] {
			continue
		}
		p := v.Packet
		if k.Destination == chain {
			add(p.RecvHeight, p.Recv, p.RecvSigner, false)
		}
		if k.Source == chain {
			add(p.AckHeight, p.Acknowledged, p.AckSigner, false)
		}
	}
	for p, rows := range a.discovery.packets {
		if p.Source != chain && p.Destination != chain {
			continue
		}
		for _, t := range rows {
			if p.Source == chain {
				add(t.AckHeight, t.Ack, t.AckSigner, false)
			}
			if p.Destination == chain {
				add(t.RecvHeight, t.Recv, t.RecvSigner, false)
			}
		}
	}
	for height, at := range a.discovery.repairs[chain] {
		add(height, at, "", true)
	}
	for height := range attempts {
		if _, ok := pending[height]; !ok {
			delete(attempts, height)
		}
	}
	jobs := []blockWork{}
	for _, b := range pending {
		if now.Before(attempts[b.height].until) {
			continue
		}
		jobs = append(jobs, b)
	}
	sort.Slice(jobs, func(i, j int) bool { return jobs[i].height > jobs[j].height })
	return jobs[:min(len(jobs), 12)]
}
func (a *Analytics) creditBlock(chain string, h int64, winners map[legKey]string) int {
	return a.creditAt(chain, h, winners, 0)
}
func (a *Analytics) creditAt(chain string, h int64, winners map[legKey]string, legacyAt int64) int {
	return a.creditIndexed(chain, h, winners, legacyAt, nil)
}
func (a *Analytics) creditIndexed(chain string, h int64, winners map[legKey]string, legacyAt int64, positions map[legKey]int) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := 0
	for k, signer := range winners {
		if signer == "" {
			continue
		}
		e := ibc.Observation{Kind: k.Kind, SrcChannel: k.SC, DstChannel: k.DC, SrcPort: k.SP, DstPort: k.DP}
		path, passive := a.discoveryPath(chain, e)
		if !passive {
			if legacyAt != 0 {
				continue
			}
			for p := range a.routes {
				if p.SourceChannel != k.SC || p.DestinationChannel != k.DC {
					continue
				}
				key := packetKey{p, k.Sequence}
				v, ok := a.history[key]
				if !ok || v.Conflict {
					continue
				}
				q := &v.Packet
				switch {
				case k.Kind == ibc.Receive && p.Destination == chain && q.RecvHeight == h && q.RecvSigner == "":
					q.RecvSigner = signer
					q.RecvPosition = positions[k]
				case k.Kind == ibc.Acknowledge && p.Source == chain && q.AckHeight == h && q.AckSigner == "":
					q.AckSigner = signer
					q.AckPosition = positions[k]
				default:
					continue
				}
				a.history[key] = v
				a.dirty = true
				n++
			}
			continue
		}
		seq, err := strconv.ParseUint(k.Sequence, 10, 64)
		if err != nil || strconv.FormatUint(seq, 10) != k.Sequence {
			continue
		}
		rows := a.discovery.packets[path]
		t, ok := rows[seq]
		if !ok {
			continue
		}
		if legacyAt > 0 {
			if k.Kind == ibc.Receive && t.Recv == legacyAt && t.RecvHeight == 0 {
				t.RecvHeight = h
			} else if k.Kind == ibc.Acknowledge && t.Ack == legacyAt && t.AckHeight == 0 {
				t.AckHeight = h
			} else {
				continue
			}
		}
		switch {
		case k.Kind == ibc.Receive && path.Destination == chain && t.RecvHeight == h && t.RecvSigner == "":
			t.RecvSigner = signer
			t.RecvPosition = positions[k]
		case k.Kind == ibc.Acknowledge && path.Source == chain && t.AckHeight == h && t.AckSigner == "":
			t.AckSigner = signer
			t.AckPosition = positions[k]
		default:
			continue
		}
		rows[seq] = t
		a.discovery.dirty = true
		n++
	}
	return n
}

func (a *Analytics) enrich(ctx context.Context, f Feed) {
	m := localDiscovery{rpc: strings.TrimSuffix(f.Observations, "/ibc/observations"), client: a.clients[f.Chain]}
	attempts := map[int64]retry{}
	for ctx.Err() == nil {
		jobs := a.work(f.Chain, attempts, time.Now())
		for _, job := range jobs {
			if ctx.Err() != nil {
				return
			}
			h := job.height
			bounded, cancel := context.WithTimeout(ctx, 3500*time.Millisecond)
			raw := m.result(bounded, fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"block_results","params":{"height":"%d"}}`, h))
			cancel()
			positions := map[legKey]int{}
			winners, ok := indexedOutcomes(raw, h, positions)
			if ok && job.repairAt != 0 {
				seen := job.repairAt
				if job.missingClock {
					seen = commitEstimate(ctx, &m, f.Chain, h)
				}
				ok = seen > 0 && a.replay(f.Chain, h, seen, raw, job.missingClock)
			}
			if ok {
				a.creditIndexed(f.Chain, h, winners, 0, positions)
				attempts[h] = retry{until: time.Now().Add(12 * time.Hour)}
			} else {
				count := min(attempts[h].count+1, 5)
				delay := []time.Duration{0, 5 * time.Second, 30 * time.Second, 5 * time.Minute, time.Hour, 12 * time.Hour}[count]
				attempts[h] = retry{time.Now().Add(delay), count}
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(250 * time.Millisecond):
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}
