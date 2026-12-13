package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PFC-Validator/pledge-streamer/extensions"
	"github.com/PFC-Validator/pledge-streamer/rollup"
	"github.com/jackc/pgx/v5/pgxpool"
)

type moduleStatus struct {
	cfg    rollup.Module
	next   atomic.Int64
	failed atomic.Bool
}
type rollupStatus struct {
	modules []*moduleStatus
}

func (w *worker) rollupMetrics(out io.Writer) {
	stats := w.aggregators.Load()
	if stats == nil {
		return
	}
	fmt.Fprintf(out, "archive_worker_aggregator_config_error %d\n", bit(len(stats.modules) == 0))
	for _, m := range stats.modules {
		fmt.Fprintf(out, "archive_worker_aggregator_next_height{name=%q,version=\"%d\"} %d\n", m.cfg.Name, m.cfg.Version, m.next.Load())
		fmt.Fprintf(out, "archive_worker_aggregator_error{name=%q,version=\"%d\"} %d\n", m.cfg.Name, m.cfg.Version, bit(m.failed.Load()))
	}
}

// No aggregator error is returned to the ingestion errgroup. A private pool
// bounds concurrency even if several modules need a long historical replay.
func (w *worker) runRollups(ctx context.Context) error {
	path := os.Getenv("PLEDGE_AGGREGATORS")
	if path == "" {
		return nil
	}
	w.aggregators.Store(new(rollupStatus))
	for ctx.Err() == nil {
		err := w.configureRollups(ctx, path)
		if ctx.Err() != nil {
			return nil
		}
		log.Printf("aggregators unavailable: %v", err)
		pause(ctx, 30*time.Second)
	}
	return nil
}

func (w *worker) configureRollups(ctx context.Context, path string) error {
	modules, err := rollup.Load(path)
	if err != nil {
		return err
	}
	cfg := w.db.Pool().Config()
	cfg.MaxConns = 2
	cfg.MinConns = 0
	cfg.MinIdleConns = 0
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return fmt.Errorf("aggregator database: %T", err)
	}
	defer pool.Close()
	setup, stop := context.WithTimeout(ctx, 5*time.Second)
	_, err = pool.Exec(setup, rollup.Schema)
	stop()
	if err != nil {
		return fmt.Errorf("aggregator schema: %w", err)
	}
	stats := new(rollupStatus)
	for _, m := range modules {
		stats.modules = append(stats.modules, &moduleStatus{cfg: m})
	}
	w.aggregators.Store(stats)
	var running sync.WaitGroup
	for _, status := range stats.modules {
		running.Go(func() {
			for ctx.Err() == nil {
				err := w.runModule(ctx, pool, status)
				if ctx.Err() != nil {
					return
				}
				status.failed.Store(true)
				log.Printf("aggregator %s v%d paused at %d: %v", status.cfg.Name, status.cfg.Version, status.next.Load(), err)
				pause(ctx, 10*time.Second)
			}
		})
	}
	running.Wait()
	return nil
}

func (w *worker) runModule(ctx context.Context, pool *pgxpool.Pool, status *moduleStatus) error {
	m := status.cfg
	vm, err := extensions.NewObserver(ctx, m.Path, m.SHA256)
	if err != nil {
		return err
	}
	defer vm.Close(context.Background())
	bind, stop := context.WithTimeout(ctx, 5*time.Second)
	processor, err := rollup.Bind(bind, pool, w.id, w.src.lane, m, vm)
	stop()
	if err != nil {
		return err
	}
	for ctx.Err() == nil {
		next, advanced, err := processor.Step(ctx)
		if next > 0 {
			status.next.Store(next)
		}
		if err != nil {
			return err
		}
		status.failed.Store(false)
		if !advanced {
			pause(ctx, time.Second)
		}
	}
	return nil
}
