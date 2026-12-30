package appviews

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

func TestObserverContinuity(t *testing.T) {
	var o Observer
	c := &Cache{Plan: &Plan{Every: 2, Queries: []Request{{Name: "balance"}}}}
	h := Head{Height: 1, Hash: make([]byte, 32), AppHash: make([]byte, 32), Time: time.Now()}
	ready := true
	current := func() (Head, bool) { return h, ready }
	calls := 0
	read := func(context.Context, Head, Request) (json.RawMessage, error) { return json.RawMessage("0"), nil }
	tick := func() *Sample {
		return o.Sample(t.Context(), current, c, read, func(got Head) { calls++; got.Hash[0] = 1 })
	}
	if tick() == nil || tick() != nil || calls != 1 || h.Hash[0] != 0 {
		t.Fatal("repeated or mutable callback")
	}
	h.Height++
	if tick() != nil || calls != 2 {
		t.Fatal("ignored cadence")
	}
	ready = false
	if tick() != nil || c.Latest() != nil {
		t.Fatal("syncing served stale sample")
	}
	ready = true
	if tick() == nil || calls != 2 {
		t.Fatal("failed to recover")
	}
	h.Height--
	if tick() != nil || c.Latest() != nil {
		t.Fatal("accepted rollback")
	}
	h.Height = 4
	if o.Sample(t.Context(), current, c, func(context.Context, Head, Request) (json.RawMessage, error) {
		h.Height++
		return json.RawMessage("1"), nil
	}, nil) != nil || c.Latest() != nil {
		t.Fatal("published across heights")
	}
}
