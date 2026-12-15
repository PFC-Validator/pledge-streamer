package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/PFC-Validator/pledge-streamer/comet"
	"github.com/PFC-Validator/pledge-streamer/internal/store"
)

func TestEndpointFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nodes.json")
	write := func(data string) {
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	const node = `"url":"https://example.org","min_height":3,"max_height":9,"requests_per_second":0.5,"max_in_flight":1`
	write("[{" + node + "}]")
	eps, err := readEndpoints(path, nil)
	if err != nil || len(eps) != 1 || eps[0] != (comet.EndpointConfig{URL: "https://example.org", MinHeight: 3, MaxHeight: 9, RequestsPerSecond: 0.5, MaxInFlight: 1}) {
		t.Fatal(eps, err)
	}
	if _, err := readEndpoints(path, eps); err == nil {
		t.Fatal("mixed file and URL flags")
	}
	for _, bad := range []string{"[]", "null", `[{"url":"https://example.org"}]`, "[{" + node + "}] []", "[{" + node + `,"anchor_height":2}]`, "[{" + node + `,"typo":1}]`} {
		write(bad)
		if _, err := readEndpoints(path, nil); err == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
}

func TestHistoryRanges(t *testing.T) {
	eps := []comet.EndpointConfig{{MinHeight: 1, MaxHeight: 6}, {MinHeight: 4, MaxHeight: 9}, {MinHeight: 7}}
	fill := fillSource{native: &source{origin: "native"}, from: 2, through: 10}
	spans, err := fill.ranges(2, 13, eps)
	if err != nil || !slices.Equal(spans, []store.Range{{Start: 2, End: 13}}) {
		t.Fatal(spans, err)
	}
	fill.oldestFirst = true
	spans, err = fill.ranges(2, 13, eps)
	want := []store.Range{{Start: 2, End: 3}, {Start: 4, End: 6}, {Start: 7, End: 9}, {Start: 10, End: 10}, {Start: 11, End: 13}}
	if err != nil || !slices.Equal(spans, want) {
		t.Fatal(spans, err)
	}
	if _, err = fill.ranges(2, 13, eps[:2]); err == nil {
		t.Fatal("accepted missing direct RPC height")
	}
	fill.through = 0
	if _, err = fill.ranges(2, 13, nil); err != nil {
		t.Fatal("native history should not require RPC", err)
	}
	fill.native.origin = ""
	if _, err = fill.ranges(2, 13, eps[:2]); err == nil {
		t.Fatal("standalone RPC gap")
	}
	if _, err = fill.ranges(0, 0, eps); err == nil {
		t.Fatal("missing bounds")
	}
	for i := int64(1); i <= 17; i++ {
		eps = append(eps, comet.EndpointConfig{MinHeight: i})
	}
	if _, err = fill.ranges(1, 17, eps); err == nil {
		t.Fatal("unbounded concurrency")
	}
}

func TestIntervalRetriesAreIndependent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		spans := []store.Range{{Start: 1, End: 3}, {Start: 4, End: 6}, {Start: 7, End: 9}}
		var failed atomic.Int64
		var calls [10]int
		fill := fillSource{oldestFirst: true}
		start := time.Now()
		err := fill.runRanges(t.Context(), spans, true, &failed, func(from, to int64) error {
			calls[from]++
			switch from {
			case 1:
				return fmt.Errorf("wrong fork: %w", store.ErrConflict)
			case 4:
				return store.ErrExpired
			case 7:
				if calls[from] <= 2 {
					return errors.New("temporary")
				}
			}
			return nil
		})
		if !errors.Is(err, store.ErrConflict) || !errors.Is(err, store.ErrExpired) || calls[1] != 1 || calls[4] != 1 || calls[7] != 3 || failed.Load() != 2 || time.Since(start) != 45*time.Second {
			t.Fatal(err, calls, failed.Load(), time.Since(start))
		}
	})
}

func TestRangeCancellationInterruptsBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		var failed atomic.Int64
		go func() {
			done <- (fillSource{oldestFirst: true}).runRanges(ctx, []store.Range{{Start: 1, End: 1}}, true, &failed, func(int64, int64) error { return errors.New("temporary") })
		}()
		synctest.Wait()
		if failed.Load() != 1 {
			t.Fatal("no failure signal")
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}

// Block the oldest provider until its sibling starts. Drop a block_results
// response once, then restart against the same database and fetch just the gap.
func TestParallelHistoryResume(t *testing.T) {
	db := temporaryArchive(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	lane := pin()
	lane.AnchorHeight, lane.AnchorHash = 7, hash(7)
	id, err := db.EnsureLane(ctx, lane)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.LiveNext(ctx, id, 7); err != nil {
		t.Fatal(err)
	}
	newer := make(chan struct{})
	var results [7]atomic.Int32
	provider := func(lo, hi int) comet.EndpointConfig {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h, _ := strconv.Atoi(r.URL.Query().Get("height"))
			if (h < lo || h > hi) && !(h == 7 && r.URL.Path == "/block") {
				t.Errorf("height %d outside %d..%d", h, lo, hi)
				w.WriteHeader(400)
				return
			}
			p := pair(lane.ChainID, h)
			switch r.URL.Path {
			case "/block":
				if h == 1 {
					select {
					case <-newer:
					case <-ctx.Done():
						w.WriteHeader(503)
						return
					}
				}
				fmt.Fprintf(w, `{"result":%s}`, p.Block)
			case "/block_results":
				n := results[h].Add(1)
				if h == 4 && n == 1 {
					close(newer)
				}
				if h == 2 && n == 1 {
					w.WriteHeader(503)
					return
				}
				fmt.Fprintf(w, `{"result":%s}`, p.Results)
			default:
				w.WriteHeader(404)
			}
		}))
		t.Cleanup(srv.Close)
		return comet.EndpointConfig{URL: srv.URL, MinHeight: int64(lo), MaxHeight: int64(hi), MaxInFlight: 1, RequestsPerSecond: 1000}
	}
	eps := []comet.EndpointConfig{provider(1, 3), provider(4, 6)}
	src, err := newSource(lane, "http://127.0.0.1:8798", false, false, eps)
	if err != nil {
		t.Fatal(err)
	}
	fill, err := src.historical(1, 6, 6)
	if err != nil {
		t.Fatal(err)
	}
	fill.oldestFirst = true
	spans, err := fill.ranges(1, 6, eps)
	if err != nil {
		t.Fatal(err)
	}
	w := &worker{src: src, db: db, id: id}
	if err = w.fillRanges(ctx, fill, spans, false); err == nil {
		t.Fatal("missing block results accepted")
	}
	if ranges, err := db.Coverage(ctx, id); err != nil || !slices.Equal(ranges, []store.Range{{Start: 1, End: 1}, {Start: 4, End: 6}}) {
		t.Fatal(ranges, err)
	}
	w = &worker{src: src, db: db, id: id}
	if err = w.fillRanges(ctx, fill, spans, false); err != nil {
		t.Fatal(err)
	}
	if ranges, err := db.Coverage(ctx, id); err != nil || !slices.Equal(ranges, []store.Range{{Start: 1, End: 6}}) {
		t.Fatal(ranges, err)
	}
	for i := 1; i <= 6; i++ {
		want := int32(1)
		if i == 2 {
			want++
		}
		if results[i].Load() != want {
			t.Fatalf("height %d requested %d times", i, results[i].Load())
		}
	}
	if next, err := db.LiveNext(ctx, id, 7); err != nil || next != 7 {
		t.Fatal("live cursor changed", next, err)
	}
}
