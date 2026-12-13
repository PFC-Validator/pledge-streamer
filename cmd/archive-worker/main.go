// Command archive-worker persists committed block/result pairs and optionally
// projects them into local summaries.
package main

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/PFC-Validator/pledge-streamer/archivefeed"
	"github.com/PFC-Validator/pledge-streamer/comet"
	"github.com/PFC-Validator/pledge-streamer/graph"
	"github.com/PFC-Validator/pledge-streamer/internal/archiveidentity"
	"github.com/PFC-Validator/pledge-streamer/internal/ingest"
	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"golang.org/x/sync/errgroup"
)

const monitor = "127.0.0.1:8799"

const captureSchema = `CREATE TABLE IF NOT EXISTS readnode_changes(
 incarnation_id bigint REFERENCES incarnations(id),height bigint NOT NULL,block_hash bytea NOT NULL,
 profile text NOT NULL,changes jsonb NOT NULL,PRIMARY KEY(incarnation_id,height,profile))`

func main() {
	if err := run(); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}
func run() error {
	pin := archiveidentity.Bind(flag.CommandLine)
	check := flag.Bool("check", false, "check the local archive worker")
	age := flag.Bool("age", false, "project a standalone RPC archive into a prepared Apache AGE graph")
	standalone := flag.Bool("standalone-rpc", false, "ingest an explicitly pinned archive from verified Comet RPC only")
	from := flag.Int64("fill-from", 0, "inclusive historical range start")
	to := flag.Int64("fill-to", 0, "inclusive historical range end")
	through := flag.Int64("historical-rpc-through", 0, "read explicit Phoenix fill heights through this inclusive cutoff directly from pinned RPC")
	only := flag.Bool("fill-only", false, "fill just the specified range and exit without moving the live cursor")
	oldest := flag.Bool("fill-oldest-first", false, "fill explicit history oldest first in parallel RPC retention ranges")
	config := flag.String("fallback-rpc-config", "", "JSON file of trusted RPC endpoints with per-node limits and height bounds")
	var endpoints []comet.EndpointConfig
	flag.Func("fallback-rpc", "trusted Comet RPC for standalone ingestion or pruned heights (repeatable)", func(url string) error {
		endpoints = append(endpoints, comet.EndpointConfig{URL: url, RequestsPerSecond: 4, MaxInFlight: 2})
		return nil
	})
	flag.Parse()
	if *check {
		resp, err := (&http.Client{Timeout: 2 * time.Second}).Get("http://" + monitor + "/health")
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			return errors.New("archive worker is stalled or unavailable")
		}
		return nil
	}
	lane, err := archiveidentity.Resolve(*pin)
	if err != nil {
		return err
	}
	if flag.NArg() != 0 || *from < 0 || *to < *from || *to == math.MaxInt64 || (*from == 0 && (*only || *to != 0)) {
		return errors.New("invalid arguments or fill interval")
	}
	if *age && *only {
		return errors.New("--age requires continuous ingestion")
	}
	endpoints, err = readEndpoints(*config, endpoints)
	if err != nil {
		return err
	}
	src, err := newSource(lane, os.Getenv("PLEDGE_READER_URL"), *standalone, *age, endpoints)
	if err != nil {
		return err
	}
	fill := fillSource{native: src}
	var explicit bool
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "historical-rpc-through" {
			explicit = true
		}
	})
	if explicit {
		fill, err = src.historical(*from, *to, *through)
		if err != nil {
			return err
		}
		log.Printf("using pinned RPC for historical heights %d..%d", *from, *through)
	}
	fill.oldestFirst = *oldest
	spans, err := fill.ranges(*from, *to, endpoints)
	if err != nil {
		return err
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("DATABASE_URL is required")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db, err := store.Open(ctx, dsn)
	if err != nil {
		return fmt.Errorf("open archive database: %T", err)
	}
	defer db.Close()
	if err = db.Migrate(ctx); err != nil {
		return err
	}
	id, err := db.EnsureLane(ctx, lane)
	if err != nil {
		return err
	}
	if _, err = db.Pool().Exec(ctx, captureSchema); err != nil {
		return err
	}

	w := &worker{src: src, db: db, id: id}
	if *only {
		head, err := src.head(ctx)
		if err != nil {
			return err
		}
		if *to > head.Tip {
			return errors.New("fill ends above committed tip")
		}
		return w.fillRanges(ctx, fill, spans, false)
	}
	group, run := errgroup.WithContext(ctx)
	group.Go(func() error { return w.serve(run) })
	group.Go(func() error { return w.runRollups(run) })
	group.Go(func() error {
		var first archivefeed.Head
		for run.Err() == nil {
			h, err := src.head(run)
			if err != nil {
				log.Printf("waiting for pinned source: %v", err)
				pause(run, 5*time.Second)
				continue
			}
			first = h
			break
		}
		if run.Err() != nil {
			return run.Err()
		}
		if first.AGE {
			group.Go(func() error { return graph.Run(run, db.Pool(), id) })
		}
		if first.Profile != "" {
			group.Go(func() error { return w.drain(run, first) })
		}
		local := store.Range{Start: max(first.Base, first.LocalFillFrom), End: first.LiveFrom - 1}
		hasLocal := first.LocalFillFrom > 0 && local.Start <= local.End
		runLocal := func() error {
			_ = w.fillRanges(run, fillSource{native: src}, []store.Range{local}, true)
			return nil
		}
		// Keep native precedence on overlaps. Disjoint opt-in history can start
		// immediately even if the local reader is temporarily unavailable.
		if hasLocal && *oldest && (*to < local.Start || *from > local.End) {
			group.Go(runLocal)
			hasLocal = false
		}
		if hasLocal || *from > 0 {
			group.Go(func() error {
				if hasLocal {
					runLocal()
				}
				if *from > 0 {
					_ = w.fillRanges(run, fill, spans, true)
				}
				return nil
			})
		}
		log.Printf("archive worker started for %s incarnation %d, tip %d", lane.Slug, lane.Incarnation, first.Tip)
		return w.follow(run, first)
	})
	return group.Wait()
}

type worker struct {
	aggregators                                       atomic.Pointer[rollupStatus]
	src                                               *source
	db                                                *store.Store
	id                                                int64
	tip, saved, progress, checked, failures, captures atomic.Int64
	failedRanges                                      atomic.Int64
	captureFailed                                     atomic.Bool
}

func pause(ctx context.Context, delay time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(delay):
	}
}

func (w *worker) backfill(ctx context.Context, fill fillSource, from, to int64) error {
	job := ingest.New(fill, w.db, w.id, 1, 2)
	if fill.oldestFirst {
		job = job.OldestFirst()
	}
	return job.Backfill(ctx, from, to)
}

// A failed history range is reported separately from live health.
func (w *worker) fillRanges(ctx context.Context, fill fillSource, spans []store.Range, retry bool) error {
	return fill.runRanges(ctx, spans, retry, &w.failedRanges, func(from, to int64) error {
		return w.backfill(ctx, fill, from, to)
	})
}

func (w *worker) follow(ctx context.Context, first archivefeed.Head) error {
	for ctx.Err() == nil {
		more, err := w.step(ctx, first)
		if err != nil {
			w.failures.Add(1)
			log.Printf("follow paused, retrying saved cursor: %v", err)
			pause(ctx, 3*time.Second)
		} else if !more {
			pause(ctx, time.Second)
		}
	}
	return ctx.Err()
}
func (w *worker) step(ctx context.Context, first archivefeed.Head) (bool, error) {
	h, err := w.src.head(ctx)
	if err != nil {
		return false, err
	}
	if h.LiveFrom != first.LiveFrom || h.Profile != first.Profile || h.AGE != first.AGE {
		return false, errors.New("source settings changed, restart worker")
	}
	next, err := w.db.LiveNext(ctx, w.id, h.LiveFrom)
	if err != nil {
		return false, err
	}
	if next > h.Tip+1 {
		return false, errors.New("source behind persisted cursor")
	}
	w.tip.Store(h.Tip)
	w.checked.Store(time.Now().Unix())
	if w.saved.Swap(next-1) != next-1 {
		w.progress.Store(time.Now().Unix())
	}
	for i := 0; i < 16 && next <= h.Tip; i++ {
		block, err := w.src.Block(ctx, next)
		if err != nil {
			return false, fmt.Errorf("fetch height %d: %w", next, err)
		}
		if err := w.db.WriteLive(ctx, w.id, ingest.ProjectBlock(block)); err != nil {
			return false, err
		}
		w.saved.Store(next)
		w.progress.Store(time.Now().Unix())
		next++
	}
	return next <= h.Tip, nil
}

// The source keeps the disk journal until its own database read confirms the
// exact row. A crash either side of the INSERT is safe to replay.
func (w *worker) drain(ctx context.Context, head archivefeed.Head) error {
	for ctx.Err() == nil {
		more, err := w.capture(ctx, head)
		w.captureFailed.Store(err != nil)
		if err != nil {
			log.Printf("capture paused: %v", err)
			pause(ctx, 5*time.Second)
		} else if !more {
			pause(ctx, time.Second)
		}
	}
	return ctx.Err()
}
func (w *worker) capture(ctx context.Context, head archivefeed.Head) (bool, error) {
	var b archivefeed.Capture
	err := w.src.get(ctx, "/v1/changes", archivefeed.MaxCapture, &b)
	if err == io.EOF {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if b.Profile != head.Profile || b.Height < head.LiveFrom || len(b.Hash) != 32 || len(b.Root) != 32 || len(b.Changes) == 0 || b.Changes[0] != '[' {
		return false, errors.New("invalid capture")
	}
	if b.Height > w.saved.Load() {
		return false, nil
	}
	result, err := w.db.Pool().Exec(ctx, `INSERT INTO readnode_changes(incarnation_id,height,block_hash,profile,changes)
 SELECT incarnation_id,height,block_hash,$4,$5 FROM blocks WHERE incarnation_id=$1 AND height=$2 AND block_hash=$3
 AND block_results->>'app_hash' IN ($6,$7)
 ON CONFLICT(incarnation_id,height,profile) DO UPDATE SET block_hash=excluded.block_hash
 WHERE readnode_changes.block_hash=excluded.block_hash AND readnode_changes.changes=excluded.changes`, w.id, b.Height, b.Hash, b.Profile, b.Changes, base64.StdEncoding.EncodeToString(b.Root), strings.ToUpper(hex.EncodeToString(b.Root)))
	if err != nil {
		return false, err
	}
	if result.RowsAffected() != 1 {
		return false, fmt.Errorf("unarchived or conflicting capture at %d", b.Height)
	}
	w.captures.Store(b.Height)
	return true, nil
}

func (w *worker) healthy(now int64) bool {
	return w.tip.Load() > 0 && now-w.checked.Load() < 60 && now-w.progress.Load() < 90 && !w.captureFailed.Load()
}
func (w *worker) serve(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(out http.ResponseWriter, r *http.Request) {
		if !w.healthy(time.Now().Unix()) {
			out.WriteHeader(503)
		}
		fmt.Fprintf(out, "tip=%d saved=%d\n", w.tip.Load(), w.saved.Load())
	})
	mux.HandleFunc("GET /metrics", func(out http.ResponseWriter, r *http.Request) {
		out.Header().Set("Content-Type", "text/plain; version=0.0.4")
		w.rollupMetrics(out)
		fmt.Fprintf(out, "archive_worker_tip %d\narchive_worker_saved %d\narchive_worker_lag %d\narchive_worker_errors_total %d\narchive_worker_capture_height %d\narchive_worker_fill_error %d\narchive_worker_healthy %d\n", w.tip.Load(), w.saved.Load(), max(0, w.tip.Load()-w.saved.Load()), w.failures.Load(), w.captures.Load(), bit(w.failedRanges.Load() > 0), bit(w.healthy(time.Now().Unix())))
	})
	srv := &http.Server{Addr: monitor, Handler: mux, ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 5 * time.Second}
	stop := context.AfterFunc(ctx, func() { _ = srv.Close() })
	defer stop()
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
func bit(v bool) int {
	if v {
		return 1
	}
	return 0
}
