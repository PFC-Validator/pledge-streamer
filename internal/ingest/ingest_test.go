package ingest

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"

	"github.com/PFC-Validator/pledge-streamer/internal/comet"
	"github.com/PFC-Validator/pledge-streamer/internal/store"
)

func TestMissingRangesNewestFirst(t *testing.T) {
	t.Parallel()
	got := MissingRanges(100, 200, []store.Range{
		{Start: 95, End: 110}, {Start: 140, End: 141}, {Start: 190, End: 205},
	})
	want := []store.Range{{Start: 142, End: 189}, {Start: 111, End: 139}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("missing intervals: got %v, want %v", got, want)
	}
}

type fakeArchive struct {
	mu      sync.Mutex
	history []int64
	fail    int64
	covered []store.Range
	written [][]int64
}

func (f *fakeArchive) Block(_ context.Context, height int64) (comet.Block, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.history = append(f.history, height)
	if height == f.fail {
		return comet.Block{}, errors.New("archive source has pruned the block")
	}
	return comet.Block{Height: height}, nil
}

func (f *fakeArchive) Coverage(context.Context, int64) ([]store.Range, error) {
	return f.covered, nil
}

func (f *fakeArchive) WriteBlocks(_ context.Context, _ int64, blocks []store.Block) error {
	var heights []int64
	for _, b := range blocks {
		heights = append(heights, b.Height)
	}
	f.written = append(f.written, heights)
	return nil
}

func (*fakeArchive) LiveNext(_ context.Context, _, initial int64) (int64, error) {
	return initial, nil
}

func (*fakeArchive) AdvanceLive(context.Context, int64, int64) error { return nil }

func TestBackfillSkipsCoverageAndKeepsPartialBatch(t *testing.T) {
	t.Parallel()
	f := &fakeArchive{fail: 15, covered: []store.Range{{Start: 17, End: 18}}}
	job := Job{rpc: f, db: f, incarnationID: 1, workers: 1, batch: 4}
	if err := job.Backfill(t.Context(), 14, 20); err == nil {
		t.Fatal("expected backfill error for height 15")
	}
	if want := []int64{20, 19, 16, 15, 14}; !reflect.DeepEqual(f.history, want) {
		t.Fatalf("read heights: got %v, want %v", f.history, want)
	}
	if want := [][]int64{{20, 19}, {16, 14}}; !reflect.DeepEqual(f.written, want) {
		t.Fatalf("committed heights: got %v, want %v", f.written, want)
	}
}
