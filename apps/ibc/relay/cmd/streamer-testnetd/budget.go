package main

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// Both Osmosis DNS names have the same operator and share one quota. Keep
// one budget across header checks, catch-up, proofs, account reads and signing.
type budget struct {
	sync.Mutex
	next, blocked time.Time
	transport     http.RoundTripper
}

func (b *budget) RoundTrip(r *http.Request) (*http.Response, error) {
	b.Lock()
	if time.Now().Before(b.blocked) {
		b.Unlock()
		return nil, fmt.Errorf("provider cooling down until %s", b.until())
	}
	when := b.next
	if when.Before(time.Now()) {
		when = time.Now()
	}
	b.next = when.Add(370 * time.Millisecond)
	b.Unlock()
	if e := sleepContext(r.Context(), time.Until(when)); e != nil {
		return nil, e
	}
	b.Lock()
	blocked := time.Now().Before(b.blocked)
	b.Unlock()
	if blocked {
		return nil, fmt.Errorf("provider cooling down until %s", b.until())
	}
	res, e := b.transport.RoundTrip(r)
	if e == nil && (res.StatusCode == http.StatusTooManyRequests || res.StatusCode == http.StatusForbidden) {
		pause := time.Minute
		if res.StatusCode == http.StatusForbidden {
			pause = 5 * time.Minute
		}
		if raw := res.Header.Get("Retry-After"); raw != "" {
			if sec, err := strconv.Atoi(raw); err == nil && sec > 0 && sec < 86400 {
				pause = max(pause, time.Duration(sec)*time.Second)
			} else if t, err := http.ParseTime(raw); err == nil {
				pause = max(pause, time.Until(t))
			}
		}
		b.Lock()
		until := time.Now().Add(pause)
		if until.After(b.blocked) {
			b.blocked = until
		}
		b.Unlock()
	}
	return res, e
}
func (b *budget) until() string {
	b.Lock()
	defer b.Unlock()
	return b.blocked.UTC().Format(time.RFC3339)
}
func sleepContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
