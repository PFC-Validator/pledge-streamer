package checkpoint

import (
	"errors"
	"testing"
	"time"
)

func TestLocateHistoricalHeader(t *testing.T) {
	end := time.Date(2026, 12, 15, 17, 48, 37, 0, time.UTC)
	const height int64 = 24211542
	for _, days := range []int{30, 90} {
		for _, spacing := range []time.Duration{5500 * time.Millisecond, 6100 * time.Millisecond} {
			target := end.AddDate(0, 0, -days)
			header := func(h int64) (Checkpoint, error) {
				if h <= 0 || h >= height {
					t.Fatalf("invalid request %d", h)
				}
				return Checkpoint{Height: h, Time: end.Add(-time.Duration(height-h) * spacing)}, nil
			}
			h, err := locate(height, end, target, header)
			if err != nil {
				t.Fatal(err)
			}
			v, _ := header(h)
			if v.Time.After(target) || target.Sub(v.Time) > time.Minute {
				t.Fatalf("got %v for %v", v.Time, target)
			}
		}
	}
}

func TestLocateRejectsMissingOrInconsistentHistory(t *testing.T) {
	end := time.Now()
	missing := errors.New("pruned")
	target := end.AddDate(0, 0, -30)
	if _, err := locate(2000000, end, target, func(int64) (Checkpoint, error) { return Checkpoint{}, missing }); !errors.Is(err, missing) {
		t.Fatal(err)
	}
	calls := 0
	stuck := func(int64) (Checkpoint, error) { calls++; return Checkpoint{Time: target.Add(time.Second)}, nil }
	if _, err := locate(2000000, end, target, stuck); err == nil || calls > 12 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
	if _, err := locate(2000000, end, end, stuck); err == nil {
		t.Fatal("accepted present block")
	}
}
