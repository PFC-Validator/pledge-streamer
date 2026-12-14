package ibc

import (
	"sort"
	"strconv"
	"time"
)

// Direction aggregates only sends still visible in this process's bounded
// window. Unmatched sends are observations, never evidence of stuck funds.
type Direction struct {
	Src          End    `json:"src"`
	Dst          End    `json:"dst"`
	Ready        bool   `json:"ready"`
	Sent         int    `json:"sent"`
	Received     int    `json:"received"`
	Acknowledged int    `json:"acknowledged"`
	Timeouts     int    `json:"timeouts"`
	Errors       int    `json:"error_acks"`
	Unmatched    int    `json:"unmatched"`
	Incomplete   int    `json:"incomplete"`
	Samples      int    `json:"timed"`
	Median       *int64 `json:"median_ms"`
	P95          *int64 `json:"p95_ms"`
	AckMedian    *int64 `json:"ack_median_ms"`
	Modeled      int    `json:"modeled"`
	Earlier      int    `json:"earlier"`
	Margin       *int64 `json:"median_margin_ms"`
	Latest       *Trace `json:"latest,omitempty"`
}
type Trace struct {
	Sequence      string `json:"sequence"`
	SendHeight    int64  `json:"send_height"`
	ReceiveHeight int64  `json:"receive_height,omitempty"`
	AckHeight     int64  `json:"ack_height,omitempty"`
	ModelHeight   int64  `json:"model_height,omitempty"`
	Status        string `json:"status"`
}

type index struct {
	blocks map[int64]int64
	events map[string]map[string]Event
}

func validate(s Snapshot, now time.Time, src, dst End) (index, bool) {
	i := index{map[int64]int64{}, map[string]map[string]Event{}}
	if len(s.Blocks) == 0 || len(s.Blocks) > MaxBlocks || len(s.Events) > MaxEvents {
		return i, false
	}
	var prev Clock
	for _, b := range s.Blocks {
		if b.Height <= prev.Height || b.Seen < prev.Seen || b.Seen < 1 {
			return i, false
		}
		i.blocks[b.Height] = b.Seen
		prev = b
	}
	age := now.UnixMilli() - prev.Seen
	if age < -1000 || age > 30000 {
		return i, false
	}
	for _, e := range s.Events {
		if e.Src != src || e.Dst != dst {
			continue
		}
		if e.Seen <= 0 || i.blocks[e.Height] != e.Seen {
			return i, false
		}
		seq, err := strconv.ParseUint(e.Sequence, 10, 64)
		if err != nil || seq == 0 || strconv.FormatUint(seq, 10) != e.Sequence {
			return i, false
		}
		switch e.Kind {
		case Send, Acknowledge, Timeout:
			if s.Chain != src.Chain {
				return i, false
			}
		case Receive, WriteAck:
			if s.Chain != dst.Chain {
				return i, false
			}
		default:
			return i, false
		}
		if i.events[e.Sequence] == nil {
			i.events[e.Sequence] = map[string]Event{}
		}
		if prior, ok := i.events[e.Sequence][e.Kind]; ok && prior != e {
			return i, false
		}
		i.events[e.Sequence][e.Kind] = e
	}
	return i, true
}

func percentile(values []int64, p int) *int64 {
	if len(values) == 0 {
		return nil
	}
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	n := values[(len(values)*p+99)/100-1]
	return &n
}

// Compare matches both ends of a transfer channel and the original sequence.
// A state change at H first has a committed app root in header H+1. Allow
// budget for local work, then wait for a destination commit and model inclusion
// in its successor. This is a scheduling scenario, not a proof or inclusion SLA.
func Compare(src, dst End, a, b Snapshot, now time.Time, budget time.Duration) Direction {
	d := Direction{Src: src, Dst: dst}
	if a.Chain != src.Chain || b.Chain != dst.Chain || budget < 0 || budget > time.Minute {
		return d
	}
	x, ok := validate(a, now, src, dst)
	if !ok {
		return d
	}
	y, ok := validate(b, now, src, dst)
	if !ok {
		return d
	}
	d.Ready = true
	var delays, acks, margins []int64
	for id, events := range x.events {
		send, ok := events[Send]
		if !ok {
			continue
		}
		d.Sent++
		trace := &Trace{Sequence: id, SendHeight: send.Height, Status: "unmatched"}
		if d.Latest == nil || send.Height > d.Latest.SendHeight || (send.Height == d.Latest.SendHeight && (len(id) > len(d.Latest.Sequence) || len(id) == len(d.Latest.Sequence) && id > d.Latest.Sequence)) {
			d.Latest = trace
		}
		recv, got := y.events[id][Receive]
		ack, done := events[Acknowledge]
		_, expired := events[Timeout]
		write, wrote := y.events[id][WriteAck]
		if expired && (got || done || wrote) {
			d.Incomplete++
			trace.Status = "conflict"
			continue
		}
		if expired {
			d.Timeouts++
			trace.Status = "timeout"
			continue
		}
		if done {
			d.Acknowledged++
			trace.AckHeight = ack.Height
			trace.Status = "acknowledged"
			if ack.Seen >= send.Seen {
				acks = append(acks, ack.Seen-send.Seen)
			}
		}
		if !got {
			d.Unmatched++
			if done || wrote {
				d.Incomplete++
			}
			continue
		}
		d.Received++
		trace.ReceiveHeight = recv.Height
		if !done {
			trace.Status = "received"
		}
		if write.Ack == "error" {
			trace.Status = "error_ack"
			d.Errors++
		}
		if recv.Seen < send.Seen || done && ack.Seen < recv.Seen {
			d.Incomplete++
			continue
		}
		delays = append(delays, recv.Seen-send.Seen)
		proof, ok := x.blocks[send.Height+1]
		if !ok || proof > recv.Seen {
			d.Incomplete++
			continue
		}
		ready := proof + budget.Milliseconds()
		j := sort.Search(len(b.Blocks), func(j int) bool { return b.Blocks[j].Seen >= ready })
		if j == 0 || j+1 >= len(b.Blocks) || b.Blocks[j-1].Height+1 != b.Blocks[j].Height || b.Blocks[j].Height+1 != b.Blocks[j+1].Height {
			d.Incomplete++
			continue
		}
		predicted := b.Blocks[j+1]
		trace.ModelHeight = predicted.Height
		d.Modeled++
		margins = append(margins, recv.Seen-predicted.Seen)
		if predicted.Height < recv.Height {
			d.Earlier++
		}
	}
	d.Samples = len(delays)
	d.Median = percentile(delays, 50)
	d.P95 = percentile(delays, 95)
	d.AckMedian = percentile(acks, 50)
	d.Margin = percentile(margins, 50)
	return d
}
