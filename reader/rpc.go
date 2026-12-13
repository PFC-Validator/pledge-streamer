package reader

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/comet"
)

// Follow reads a trusted Comet RPC. WebSocket notifications only wake the
// loop. Height, hash, ordered transaction results and parent come from RPC.
// A restart replays from the pin, so prefer a recent checkpoint.
func (r *Reader) Follow(ctx context.Context, urls ...string) error {
	if r.cfg.Admissions || r.cfg.Local != nil {
		return errors.New("RPC mode does not supply native hooks")
	}
	l := r.cfg.Lane
	cfg := comet.Config{ChainID: l.ChainID, AnchorHeight: l.AnchorHeight, AnchorHash: l.AnchorHash}
	for _, url := range urls {
		cfg.Endpoints = append(cfg.Endpoints, comet.EndpointConfig{URL: url, RequestsPerSecond: 8, MaxInFlight: 2})
	}
	c, err := comet.New(cfg)
	if err != nil {
		return err
	}
	run, stop := context.WithCancel(ctx)
	defer stop()
	notify := make(chan struct{}, 1)
	go func() {
		for run.Err() == nil {
			_ = c.Watch(run, func(int64) {
				select {
				case notify <- struct{}{}:
				default:
				}
			})
			select {
			case <-run.Done():
				return
			case <-time.After(5 * time.Second):
			}
		}
	}()
	next := l.AnchorHeight
	for ctx.Err() == nil {
		tip, err := c.Tip(ctx)
		if err == nil && tip >= next {
			for ; next <= tip && ctx.Err() == nil; next++ {
				b, e := c.Block(ctx, next)
				if e != nil {
					err = e
					break
				}
				if e = r.install(b, next == tip && time.Since(b.Time) < time.Minute && time.Until(b.Time) < 5*time.Second, "rpc"); e != nil {
					return e
				}
			}
		}
		if err != nil {
			log.Printf("RPC unavailable at height %d, retrying: %v", next, err)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(3 * time.Second):
			}
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-notify:
		case <-time.After(3 * time.Second):
		}
	}
	return ctx.Err()
}
