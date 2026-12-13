package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PFC-Validator/pledge-streamer/comet"
	"github.com/PFC-Validator/pledge-streamer/internal/store"
)

// Keep the lane's trusted anchor for every node, even for a bounded fill.
func readEndpoints(path string, urls []comet.EndpointConfig) ([]comet.EndpointConfig, error) {
	if path == "" {
		return urls, nil
	}
	if len(urls) > 0 {
		return nil, errors.New("choose either --fallback-rpc-config or --fallback-rpc")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var endpoints []comet.EndpointConfig
	d := json.NewDecoder(f)
	d.DisallowUnknownFields()
	if d.Decode(&endpoints) != nil || d.Decode(new(any)) != io.EOF || len(endpoints) == 0 {
		return nil, errors.New("expected a nonempty JSON array of RPC endpoints")
	}
	for i, ep := range endpoints {
		if ep.AnchorHeight != 0 || ep.AnchorHash != "" || ep.WSURL != "" || ep.URL == "" || ep.RequestsPerSecond <= 0 || ep.MaxInFlight <= 0 {
			return nil, fmt.Errorf("RPC %d requires url, positive requests_per_second and max_in_flight, and no anchor or websocket override", i+1)
		}
	}
	// comet.New validates URL uniqueness, height bounds and rate ceilings.
	return endpoints, nil
}

// Start at each retention boundary so a newer provider can make progress
// while older nodes serve heights that only they retain.
func (s fillSource) ranges(from, to int64, endpoints []comet.EndpointConfig) ([]store.Range, error) {
	if !s.oldestFirst {
		return []store.Range{{Start: from, End: to}}, nil
	}
	if from < 1 {
		return nil, errors.New("--fill-oldest-first requires an explicit fill interval")
	}
	// Direct RPC reads are mandatory only in standalone mode or through the
	// explicit Phoenix cutoff. A native tail stays on the normal reader path.
	end := to
	if s.through > 0 {
		end = s.through
	}
	cuts := []int64{from, end + 1}
	for _, ep := range endpoints {
		if ep.MinHeight > from && ep.MinHeight <= end {
			cuts = append(cuts, ep.MinHeight)
		}
		if ep.MaxHeight >= from && ep.MaxHeight < end {
			cuts = append(cuts, ep.MaxHeight+1)
		}
	}
	slices.Sort(cuts)
	cuts = slices.Compact(cuts)
	var ranges []store.Range
	for i, lo := range cuts[:len(cuts)-1] {
		hi := cuts[i+1] - 1
		if s.native.origin == "" || s.through > 0 {
			if !slices.ContainsFunc(endpoints, func(ep comet.EndpointConfig) bool {
				return ep.MinHeight <= lo && (ep.MaxHeight == 0 || ep.MaxHeight >= hi)
			}) {
				return nil, fmt.Errorf("no configured RPC covers history interval %d..%d", lo, hi)
			}
		}
		ranges = append(ranges, store.Range{Start: lo, End: hi})
	}
	if end < to {
		ranges = append(ranges, store.Range{Start: end + 1, End: to})
	}
	if len(ranges) > 16 {
		return nil, errors.New("more than 16 parallel fill ranges, narrow the interval or simplify RPC bounds")
	}
	return ranges, nil
}

// Each interval resumes independently from committed coverage. Do not cancel
// healthy siblings on a pruned node or clear another interval's error metric.
func (s fillSource) runRanges(ctx context.Context, spans []store.Range, retry bool, failed *atomic.Int64, attempt func(int64, int64) error) error {
	var group sync.WaitGroup
	errs := make([]error, len(spans))
	for i, span := range spans {
		group.Go(func() {
			for delay := 15 * time.Second; ; delay = min(delay*2, 5*time.Minute) {
				if err := ctx.Err(); err != nil {
					errs[i] = err
					return
				}
				err := attempt(span.Start, span.End)
				if err == nil {
					if errs[i] != nil {
						failed.Add(-1)
						errs[i] = nil
					}
					return
				}
				if errs[i] == nil {
					failed.Add(1)
				}
				errs[i] = fmt.Errorf("fill %d..%d: %w", span.Start, span.End, err)
				if !retry || ctx.Err() != nil || (s.oldestFirst && (errors.Is(err, store.ErrConflict) || errors.Is(err, store.ErrExpired))) {
					log.Printf("fill stopped: %v", errs[i])
					return
				}
				if !s.oldestFirst {
					delay = 30 * time.Second
				}
				log.Printf("retrying in %s: %v", delay, errs[i])
				pause(ctx, delay)
			}
		})
	}
	group.Wait()
	return errors.Join(errs...)
}
