package main

import "fmt"

// A block is not a batch. A transaction position is one-based in the
// successful result index. Scope it to this chain and block across both feeds.
type txSlot struct {
	height   int64
	position int
}

type txLegs struct {
	count    int
	streamer int
}

type operationStats struct {
	Indexed    int      `json:"indexed_legs"`
	Batches    int      `json:"batches"`
	Batched    int      `json:"batched_legs"`
	Largest    int      `json:"largest_batch"`
	Streamer   int      `json:"streamer_batches"`
	TimeoutAge legStats `json:"timeout_age"`
	slots      map[txSlot]txLegs
}

func (o *operationStats) index(height int64, pos int, software string) {
	if height <= 0 || pos <= 0 {
		return
	}
	if o.slots == nil {
		o.slots = make(map[txSlot]txLegs)
	}
	k := txSlot{height, pos}
	n := o.slots[k]
	n.count++
	if software == "Streamer" {
		n.streamer++
	}
	o.slots[k] = n
	o.Indexed++
}
func (o *operationStats) finish() {
	for _, n := range o.slots {
		if n.count < 2 {
			continue
		}
		o.Batches++
		o.Batched += n.count
		o.Largest = max(o.Largest, n.count)
		if n.streamer == n.count {
			o.Streamer++
		}
	}
	o.slots = nil
	o.TimeoutAge.finish()
}

func (o operationStats) metrics(chain string) string {
	return fmt.Sprintf("streamer_portal_window_indexed_legs{chain=%q} %d\nstreamer_portal_window_batches{chain=%q} %d\nstreamer_portal_window_streamer_batches{chain=%q} %d\nstreamer_portal_window_batched_legs{chain=%q} %d\nstreamer_portal_window_timeouts{chain=%q} %d\nstreamer_portal_window_timed_timeouts{chain=%q} %d\n", chain, o.Indexed, chain, o.Batches, chain, o.Streamer, chain, o.Batched, chain, o.TimeoutAge.Count, chain, o.TimeoutAge.Samples)
}
