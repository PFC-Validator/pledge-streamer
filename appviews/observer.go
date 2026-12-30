package appviews

import (
	"bytes"
	"context"
	"log"
	"time"
)

// Observer samples verified local state outside consensus. Consensus adapters
// supply current identity, availability and their SDK query implementation.
type Observer struct {
	observed, emitted int64
}

// Sample is serial. Notifications may coalesce, and a repeated tick at the
// same height must not cause a second commit notification.
func (o *Observer) Sample(ctx context.Context, head func() (Head, bool), cache *Cache, read Read, onCommit func(Head)) *Sample {
	h, ok := head()
	if !ok || h.Height < 1 || len(h.Hash) != 32 || len(h.AppHash) != 32 || h.Height < o.observed || h.Height < o.emitted {
		if cache != nil {
			cache.Clear()
		}
		o.observed = 0
		return nil
	}
	if onCommit != nil && h.Height > o.emitted {
		o.emitted = h.Height
		event := h
		event.Hash, event.AppHash = bytes.Clone(h.Hash), bytes.Clone(h.AppHash)
		onCommit(event)
	}
	if cache == nil {
		return nil
	}
	if prev := cache.Latest(); prev != nil && prev.Height == h.Height && !sameHead(prev.Head, h) {
		cache.Clear()
		o.observed = 0
		return nil
	}
	if o.observed != 0 && h.Height-o.observed < cache.Plan.Every {
		return nil
	}
	o.observed = h.Height
	run, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	sample, err := cache.Observe(run, h, read, func() bool {
		now, ok := head()
		return ok && sameHead(now, h)
	})
	if err != nil {
		cache.Clear()
		log.Printf("view gap at %d: %v", h.Height, err)
		return nil
	}
	return sample
}

func sameHead(a, b Head) bool {
	return a.Height == b.Height && bytes.Equal(a.Hash, b.Hash) && bytes.Equal(a.AppHash, b.AppHash)
}

// Watch uses events only for wakeups. A failed or lost subscription still
// permits a local snapshot on the retry tick. No network fallback is used.
func Watch[T any](ctx context.Context, quit <-chan struct{}, subscribe func(context.Context, string) (<-chan T, <-chan struct{}), unsubscribe func(context.Context, string) error, sample func(context.Context)) {
	const id = "streamer-application-views"
	var events <-chan T
	var lost <-chan struct{}
	defer func() {
		if events != nil {
			stop, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_ = unsubscribe(stop, id)
		}
	}()
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for ctx.Err() == nil {
		if events == nil {
			events, lost = subscribe(ctx, id)
		}
		sample(ctx)
		select {
		case <-ctx.Done():
			return
		case <-quit:
			return
		case <-tick.C:
		case _, ok := <-events:
			if !ok {
				events = nil
			}
		case <-lost:
			events = nil
		}
	}
}
