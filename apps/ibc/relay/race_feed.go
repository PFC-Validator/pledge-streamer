package relay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"golang.org/x/sync/errgroup"
)

// Only the local loopback feed is sampled. Waiting mesh peers wake on a
// changed height; one worker never polls another for unchanged snapshots.
type feedHub struct {
	mu      sync.Mutex
	changed chan struct{}
	current ibc.Snapshot
}
type afterHeight struct{}

func tipHeight(s ibc.Snapshot) int64 {
	if len(s.Blocks) == 0 {
		return 0
	}
	return s.Blocks[len(s.Blocks)-1].Height
}
func (h *feedHub) publish(s ibc.Snapshot) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if tipHeight(s) <= tipHeight(h.current) {
		return
	}
	h.current = s
	close(h.changed)
	h.changed = make(chan struct{})
}
func (h *feedHub) get(ctx context.Context) (ibc.Snapshot, error) {
	after, _ := ctx.Value(afterHeight{}).(int64)
	h.mu.Lock()
	s, ch := h.current, h.changed
	h.mu.Unlock()
	if after > 0 && tipHeight(s) == after {
		select {
		case <-ctx.Done():
			return ibc.Snapshot{}, ctx.Err()
		case <-ch:
		case <-time.After(4 * time.Second):
		}
		h.mu.Lock()
		s = h.current
		h.mu.Unlock()
	}
	if len(s.Blocks) == 0 || time.Since(time.UnixMilli(s.Blocks[len(s.Blocks)-1].Seen)) > 30*time.Second {
		return ibc.Snapshot{}, errors.New("no fresh feed")
	}
	return s, nil
}

type feedUpdate struct {
	chain    string
	snap     ibc.Snapshot
	previous int64
}

func watchRaceFeed(ctx context.Context, n *endpoint, local *feedHub, out chan<- feedUpdate) error {
	var h int64
	var warned time.Time
	for ctx.Err() == nil {
		client := *n
		if local == nil && h > 0 {
			client.feed += fmt.Sprintf("?after=%d", h)
		}
		s, e := client.snapshot(ctx)
		if e != nil && time.Since(warned) > 30*time.Second {
			warned = time.Now()
			slog.Warn("waiting for race feed", "chain", n.chain, "error", e)
		}
		if e == nil && tipHeight(s) > h {
			if local != nil {
				local.publish(s)
			}
			select {
			case out <- feedUpdate{n.chain, s, h}:
			case <-ctx.Done():
				return nil
			}
			h = tipHeight(s)
			if local == nil {
				continue
			}
		}
		delay := 150 * time.Millisecond
		if e != nil {
			delay = time.Second
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
	}
	return nil
}
func (w *worker) runRaces(ctx context.Context, hub *feedHub) error {
	history, err := openRaces(w.cfg.Race.File, w.cfg.Chain)
	if err != nil {
		return err
	}
	g, ctx := errgroup.WithContext(ctx)
	srv := &http.Server{Addr: w.cfg.Race.address(), Handler: history, ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 5 * time.Second}
	g.Go(func() error {
		err := srv.ListenAndServe()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	})
	g.Go(func() error { <-ctx.Done(); return srv.Close() })
	feeds := make(chan feedUpdate, 8)
	g.Go(func() error { return watchRaceFeed(ctx, w.local, hub, feeds) })
	for _, n := range w.peers {
		g.Go(func() error { return watchRaceFeed(ctx, n, nil, feeds) })
	}
	// Keep transport connections active even when the channel is quiet.
	g.Go(func() error {
		tick := time.NewTicker(25 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-tick.C:
				if _, err := w.execution.Status(ctx); err != nil {
					slog.Warn("execution warmup", "error", err)
				}
			}
		}
	})
	outcomes := make(chan ibc.Event, 1024)
	attempts := make(chan Job, 128)
	for range 2 {
		g.Go(func() error {
			for {
				select {
				case <-ctx.Done():
					return nil
				case e := <-outcomes:
					kind := "recv"
					if e.Kind == ibc.Acknowledge {
						kind = "ack"
					}
					row := newRow(Job{kind, e})
					lookup, cancel := context.WithTimeout(ctx, 20*time.Second)
					row.Winner = w.identify(lookup, e)
					cancel()
					history.store(row, true)
				}
			}
		})
		g.Go(func() error {
			for {
				select {
				case <-ctx.Done():
					return nil
				case j := <-attempts:
					row := newRow(j)
					row.HintHeight = j.Hint.Height
					history.mu.Lock()
					row.DetectedMS = history.rows[row.ID].DetectedMS
					history.mu.Unlock()
					row.Status = "simulated"
					if time.Now().UnixMilli()-row.DetectedMS > 15000 {
						row.Status = "queue_expired"
					} else if e := w.sprint(ctx, w.cfg.Routes[0], j, &row); e != nil {
						row.Error = e.Error()
						row.Status = "failed"
						if errors.Is(e, ErrDone) {
							row.Status = "already_settled_or_expired"
						}
						if errors.Is(e, ErrWait) {
							row.Status = "waiting"
						}
					}
					if row.Status == "simulated" && w.cfg.Race.VerifyOnly {
						row.Status = "verified"
					}
					history.store(row, false)
				}
			}
		})
	}
	g.Go(func() error {
		route := w.cfg.Routes[0]
		for {
			select {
			case <-ctx.Done():
				return nil
			case f := <-feeds:
				now := time.Now().UnixMilli()
				history.mu.Lock()
				history.heads[f.chain] = tipHeight(f.snap)
				history.observed[f.chain] = now
				history.mu.Unlock()
				for i := len(f.snap.Events) - 1; i >= 0; i-- {
					e := f.snap.Events[i]
					if e.Height <= f.previous {
						continue
					}
					if f.chain == route.A.Chain {
						kind := "recv"
						if e.Kind == ibc.Acknowledge && e.Src == route.A && e.Dst == route.B {
							kind = "ack"
						} else if e.Kind != ibc.Receive || e.Src != route.B || e.Dst != route.A {
							continue
						}
						id := Job{kind, e}.id()
						history.mu.Lock()
						old := history.rows[id]
						history.mu.Unlock()
						if old.Winner.Signer != "" && old.Winner.CommitMS > 0 {
							continue
						}
						select {
						case outcomes <- e:
						case <-ctx.Done():
							return nil
						}
						continue
					}
					kind := "recv"
					if e.Kind == ibc.WriteAck {
						kind = "ack"
					}
					j := Job{kind, e}
					if !matches(j, route.A, route.B) {
						continue
					}
					row := newRow(j)
					row.HintHeight = e.Height
					history.mu.Lock()
					prior := history.rows[row.ID]
					history.mu.Unlock()
					if prior.HintHeight > 0 {
						continue
					}
					// Do not turn a restored window into hundreds of fresh races.
					if now-e.Seen > 30000 || prior.Winner.Height != 0 {
						row.Status = "historical"
						history.store(row, false)
						continue
					}
					row.Status = "running"
					row.DetectedMS = now
					history.store(row, false)
					select {
					case attempts <- j:
					default:
						row.Status = "queue_full"
						history.store(row, false)
					}
				}
			}
		}
	})
	return g.Wait()
}
