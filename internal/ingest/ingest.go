package ingest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/PFC-Validator/pledge-streamer/comet"
	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"github.com/PFC-Validator/pledge-streamer/internal/txwire"
)

type blockSource interface {
	Block(context.Context, int64) (comet.Block, error)
}

type liveSource interface {
	Tip(context.Context) (int64, error)
	Watch(context.Context, func(int64)) error
}

type blockStore interface {
	Coverage(context.Context, int64) ([]store.Range, error)
	WriteBlocks(context.Context, int64, []store.Block) error
	LiveNext(context.Context, int64, int64) (int64, error)
	AdvanceLive(context.Context, int64, int64) error
}

type Job struct {
	rpc           blockSource
	db            blockStore
	incarnationID int64
	workers       int
	batch         int64
	oldestFirst   bool
}

func New(rpc blockSource, db blockStore, incarnationID int64, workers int, batch int64) Job {
	return Job{rpc: rpc, db: db, incarnationID: incarnationID, workers: max(1, workers), batch: max(1, batch)}
}

type blockFetch struct {
	block store.Block
	err   error
}

// MissingRanges returns uncovered inclusive intervals, newest first.
func MissingRanges(from, to int64, covered []store.Range) []store.Range {
	var missing []store.Range
	// Coverage is returned ordered by start height.
	for i := len(covered) - 1; i >= 0 && from <= to; i-- {
		interval := covered[i]
		if interval.Start > to || interval.End < from {
			continue
		}
		if interval.End < to {
			missing = append(missing, store.Range{Start: interval.End + 1, End: to})
		}
		to = interval.Start - 1
	}
	if from <= to {
		missing = append(missing, store.Range{Start: from, End: to})
	}
	return missing
}

// OldestFirst returns a copy that fills missing ranges in ascending order.
func (j Job) OldestFirst() Job {
	j.oldestFirst = true
	return j
}

func (j Job) Backfill(ctx context.Context, from, to int64) error {
	covered, err := j.db.Coverage(ctx, j.incarnationID)
	if err != nil {
		return fmt.Errorf("read backfill checkpoint: %w", err)
	}
	total := int64(0)
	loggedAt := time.Now()
	gaps := MissingRanges(from, to, covered)
	if j.oldestFirst {
		slices.Reverse(gaps)
	}
	for _, gap := range gaps {
		first, last, step := gap.End, gap.Start, int64(-1)
		if j.oldestFirst {
			first, last, step = gap.Start, gap.End, 1
		}
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			// Clamp the stride before adding it at either end of the range.
			distance := (last - first) * step
			end := first + step*min(j.batch-1, distance)
			fetched := j.fetch(ctx, first, end, step)
			blocks := make([]store.Block, 0, len(fetched))
			var fetchErr error
			for k, item := range fetched {
				if item.err == nil {
					blocks = append(blocks, item.block)
				} else if fetchErr == nil {
					fetchErr = fmt.Errorf("backfill height %d: %w", first+step*int64(k), item.err)
				}
			}
			if len(blocks) > 0 {
				if err := j.db.WriteBlocks(ctx, j.incarnationID, blocks); err != nil {
					return fmt.Errorf("write backfill heights %d–%d: %w", min(first, end), max(first, end), err)
				}
				total += int64(len(blocks))
			}
			if fetchErr != nil {
				return fetchErr
			}
			if time.Since(loggedAt) >= 15*time.Second {
				slog.Info("backfill progress", "incarnation_id", j.incarnationID, "from_height", from, "to_height", to, "lowest_height", min(first, end), "highest_height", max(first, end), "written", total)
				loggedAt = time.Now()
			}
			if end == last {
				break
			}
			first = end + step
		}
	}
	slog.Info("backfill complete", "incarnation_id", j.incarnationID, "from_height", from, "to_height", to, "written", total)
	return nil
}

func (j Job) Live(ctx context.Context, source liveSource, poll time.Duration, initial int64) error {
	if initial == 0 {
		var err error
		initial, err = source.Tip(ctx)
		if err != nil {
			return fmt.Errorf("locate initial live tip: %w", err)
		}
	}
	next, err := j.db.LiveNext(ctx, j.incarnationID, initial)
	if err != nil {
		return fmt.Errorf("read live checkpoint: %w", err)
	}
	slog.Info("live ingestion started", "incarnation_id", j.incarnationID, "next_height", next)
	hints := make(chan int64, 1)
	watchCtx, stopWatch := context.WithCancel(ctx)
	defer stopWatch()
	go followSocket(watchCtx, source, hints, poll)

	timer := time.NewTimer(0)
	defer timer.Stop()
	var target int64
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case hint := <-hints:
			target = max(target, hint)
		case <-timer.C:
			tip, err := source.Tip(ctx)
			if err != nil {
				slog.Warn("could not poll live tip", "incarnation_id", j.incarnationID, "error", err)
			} else {
				target = max(target, tip)
			}
			timer.Reset(poll)
		}
		if target < next {
			continue
		}
		for next <= target {
			end := min(target, next+j.batch-1)
			fetched := j.fetch(ctx, next, end, 1)
			blocks := make([]store.Block, 0, len(fetched))
			for _, item := range fetched {
				if item.err != nil {
					slog.Warn("live block unavailable, will retry", "incarnation_id", j.incarnationID,
						"height", next+int64(len(blocks)), "error", item.err)
					break
				}
				blocks = append(blocks, item.block)
			}
			if len(blocks) > 0 {
				if err := j.db.WriteBlocks(ctx, j.incarnationID, blocks); err != nil {
					return fmt.Errorf("write live heights %d–%d: %w", next, next+int64(len(blocks))-1, err)
				}
				next += int64(len(blocks))
				if err := j.db.AdvanceLive(ctx, j.incarnationID, next); err != nil {
					return fmt.Errorf("save live checkpoint: %w", err)
				}
			}
			if len(blocks) < len(fetched) {
				// Discard later results after a gap. Resume the same height on the next poll.
				hintsUntil(ctx, poll)
				break
			}
		}
	}
}

func followSocket(ctx context.Context, source liveSource, hints chan int64, poll time.Duration) {
	for ctx.Err() == nil {
		err := source.Watch(ctx, func(height int64) {
			select {
			case hints <- height:
			default:
			}
		})
		if err != nil && !errors.Is(err, context.Canceled) {
			slog.Debug("live websocket disconnected", "error", err)
		}
		hintsUntil(ctx, poll)
	}
}

func hintsUntil(ctx context.Context, delay time.Duration) {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

func (j Job) fetch(ctx context.Context, start, end, step int64) []blockFetch {
	count := int((end-start)/step + 1)
	results := make([]blockFetch, count)
	queue := make(chan int)
	var workers sync.WaitGroup
	for range min(j.workers, count) {
		workers.Go(func() {
			for i := range queue {
				height := start + int64(i)*step
				block, err := j.rpc.Block(ctx, height)
				if err != nil {
					results[i].err = err
				} else {
					results[i].block = ProjectBlock(block)
				}
			}
		})
	}
	for i := range results {
		queue <- i
	}
	close(queue)
	workers.Wait()
	return results
}

func ProjectBlock(block comet.Block) store.Block {
	out := store.Block{
		Height: block.Height, Time: block.Time, Hash: block.Hash, ParentHash: block.ParentHash,
		ProposerAddress: block.ProposerAddress, Header: block.Header, LastCommit: block.LastCommit, Results: block.Results,
		Transactions: make([]store.Transaction, len(block.Transactions)),
	}
	for i, tx := range block.Transactions {
		memo, messages := txwire.DecodeTx(tx.Raw)
		out.Transactions[i] = store.Transaction{
			Raw: tx.Raw, Code: uint32(tx.Code), GasWanted: tx.GasWanted,
			GasUsed: tx.GasUsed, Memo: memo, Messages: messages,
		}
	}
	return out
}
