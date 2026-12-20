package main

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"strconv"
	"time"
)

// Both the paired observer and the passive feed can name a route, even on
// different ends of one packet. Only the portal's recovery allowlist decides
// which store owns a packet. Neither feed expands that allowlist.
func (a *Analytics) pairedEvent(chain string, e ibc.Event) {
	if e.Kind == ibc.Receive || e.Kind == ibc.WriteAck {
		if chain != e.Dst.Chain {
			return
		}
	} else if chain != e.Src.Chain {
		return
	}
	if !feedID.MatchString(e.Src.Chain) || !feedID.MatchString(e.Dst.Chain) || e.Src.Chain == e.Dst.Chain {
		return
	}
	a.storeEvent(chain, ibc.Observation{SrcPort: "transfer", DstPort: "transfer", SrcChannel: e.Src.Channel, DstChannel: e.Dst.Channel, Sequence: e.Sequence, Kind: e.Kind, Height: e.Height, Seen: e.Seen})
}

func (a *Analytics) importPaired(p packet) {
	send := func(chain, kind string, t, h int64) {
		if t > 0 {
			a.pairedEvent(chain, ibc.Event{Kind: kind, Height: h, Seen: t, Sequence: p.Sequence, Src: ibc.End{Chain: p.Source, Channel: p.SourceChannel}, Dst: ibc.End{Chain: p.Destination, Channel: p.DestinationChannel}})
		}
	}
	send(p.Source, ibc.Send, p.Send, p.SendHeight)
	send(p.Source, ibc.Timeout, p.Timeout, 0)
	send(p.Source, ibc.Acknowledge, p.Acknowledged, p.AckHeight)
	send(p.Destination, ibc.Receive, p.Recv, p.RecvHeight)
	send(p.Destination, ibc.WriteAck, p.Written, p.WriteAckHeight)
}

func (a *Analytics) storeEvent(chain string, e ibc.Observation) {
	seq, err := strconv.ParseUint(e.Sequence, 10, 64)
	if err != nil || seq == 0 || strconv.FormatUint(seq, 10) != e.Sequence || !channelNumber.MatchString(e.SrcChannel) || !channelNumber.MatchString(e.DstChannel) || !portID.MatchString(e.SrcPort) || !portID.MatchString(e.DstPort) {
		return
	}
	d := &a.discovery
	path, ok := a.discoveryPath(chain, e)
	if !ok {
		// The configured observer supplies richer ACK and recovery evidence.
		return
	}
	rows := d.packets[path]
	if rows == nil {
		if len(d.packets) >= discoveryPathLimit {
			d.dropped = max(d.dropped, e.Seen)
			d.dirty = true
			return
		}
		rows = map[uint64]packetTimes{}
		d.packets[path] = rows
	}
	t, found := rows[seq]
	var at, height *int64
	switch e.Kind {
	case ibc.Send:
		at = &t.Send
	case ibc.Receive:
		at, height = &t.Recv, &t.RecvHeight
	case ibc.WriteAck:
		at = &t.Written
	case ibc.Acknowledge:
		at, height = &t.Ack, &t.AckHeight
	case ibc.Timeout:
		at = &t.Timeout
	default:
		return
	}
	if *at == 0 || (height != nil && *height == 0 && *at == e.Seen && e.Height > 0) {
		*at = e.Seen
		if height != nil {
			*height = e.Height
		}
		if !found {
			d.count++
		}
		rows[seq] = t
		d.dirty = true
	}
}

// A legacy row has only its clock. Use a unique exact match as a lookup
// hint. Crediting the wallet still requires the packet in that exact block.
func (a *Analytics) restoreHeights(s ibc.Snapshot) {
	byTime := map[int64]int64{}
	for _, c := range s.Blocks {
		if _, ok := byTime[c.Seen]; ok {
			byTime[c.Seen] = 0
		} else {
			byTime[c.Seen] = c.Height
		}
	}
	for p, rows := range a.discovery.packets {
		if p.Source != s.Chain && p.Destination != s.Chain {
			continue
		}
		for seq, t := range rows {
			old := t
			if p.Source == s.Chain && t.AckHeight == 0 {
				t.AckHeight = byTime[t.Ack]
			}
			if p.Destination == s.Chain && t.RecvHeight == 0 {
				t.RecvHeight = byTime[t.Recv]
			}
			if old != t {
				rows[seq] = t
				a.discovery.dirty = true
			}
		}
	}
}

func (d *discoveryState) gap(chain string, at int64) {
	d.gaps[chain] = max(d.gaps[chain], at)
	d.dirty = true
}

// Eviction alone is normal. Repair only a cursor overrun, from the
// authenticated reader. With a known cursor use the same bounded replay
// as bridge resets. On first attachment never scan back to genesis.
func (a *Analytics) queueGap(chain string, after, through, now int64) {
	if after > 0 {
		a.bridgeGap(chain, after, through, now)
		return
	}
	d := &a.discovery
	d.dirty = true
	if d.repairs[chain] == nil {
		d.repairs[chain] = map[int64]int64{}
	}
	found := int64(0)
	for _, c := range d.clocks[chain] {
		if c.Height <= after || c.Height > through || c.Seen <= now-retentionMS {
			continue
		}
		if len(d.repairs[chain]) >= ibc.MaxBlocks {
			break
		}
		d.repairs[chain][c.Height] = c.Seen
		found++
	}
	if found != through-after {
		d.gap(chain, now)
	}
}

func (a *Analytics) repair(chain string, height, seen int64, raw []byte) bool {
	return a.replay(chain, height, seen, raw, false)
}
func (a *Analytics) replay(chain string, height, seen int64, raw []byte, estimated bool) bool {
	o, err := ibc.NewUnpaired(chain)
	if err != nil {
		return false
	}
	o.Observe(chain, height, "local", time.UnixMilli(seen), raw)
	batch := o.Discovery(0)
	if batch.Height != height || batch.Rejected != 0 || batch.Evicted != 0 {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, e := range batch.Events {
		path, ok := a.discoveryPath(chain, e)
		if !ok {
			continue
		}
		seq, _ := strconv.ParseUint(e.Sequence, 10, 64)
		before := a.discovery.packets[path][seq]
		a.storeEvent(chain, e)
		if rows := a.discovery.packets[path]; estimated && rows != nil {
			if t, exists := rows[seq]; exists && t != before {
				t.Estimated = true
				rows[seq] = t
			}
		}
	}
	delete(a.discovery.repairs[chain], height)
	a.discovery.dirty = true
	return true
}

// A missing local clock is explicitly distinct from a reader observation.
// Store the sentinel only in the repair queue, never in packet times.
const missingClock int64 = -1

func (a *Analytics) bridgeGap(chain string, after, through, now int64) {
	if after <= 0 || through <= after {
		return
	}
	d := &a.discovery
	if d.repairs[chain] == nil {
		d.repairs[chain] = map[int64]int64{}
	}
	if through-after > ibc.MaxBlocks {
		d.gap(chain, now)
		after = through - ibc.MaxBlocks
	}
	for h := through; h > after; h-- {
		if _, exists := d.repairs[chain][h]; exists {
			continue
		}
		if len(d.repairs[chain]) >= ibc.MaxBlocks {
			d.gap(chain, now)
			break
		}
		d.repairs[chain][h] = missingClock
	}
	for _, c := range d.clocks[chain] {
		if c.Height > after && c.Height <= through {
			d.repairs[chain][c.Height] = c.Seen
		}
	}
	d.dirty = true
}
func commitEstimate(ctx context.Context, m *localDiscovery, chain string, height int64) int64 {
	var c struct {
		Signed struct {
			Header struct {
				Height json.Number
				Chain  string `json:"chain_id"`
				Time   time.Time
			} `json:"header"`
		} `json:"signed_header"`
	}
	b := m.result(ctx, fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"commit","params":{"height":"%d"}}`, height+1))
	if json.Unmarshal(b, &c) != nil {
		return 0
	}
	h := c.Signed.Header
	if h.Chain != chain || h.Height.String() != strconv.FormatInt(height+1, 10) || h.Time.IsZero() || h.Time.After(time.Now().Add(2*time.Second)) {
		return 0
	}
	return h.Time.UnixMilli()
}
