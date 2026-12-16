package votes

import (
	"sync"
	"testing"
	"time"
)

func TestBook(t *testing.T) {
	var b Book[string]
	now := time.Now()
	b.Refresh([]string{"A", "B"})
	b.Observe("A", 20, 1, 2, "first", now)
	for _, v := range [][3]int64{{19, 2, 1}, {20, 0, 2}, {20, 1, 1}, {20, 1, 2}, {20, 2, 3}} {
		b.Observe("A", v[0], int32(v[1]), int32(v[2]), "wrong", now)
	}
	if b.Relay("A", 20, now) != "first" || b.Relay("A", 22, now) != "" || b.Relay("A", 20, now.Add(15*time.Second)) != "" {
		t.Fatal("vote ordering or stale vote")
	}
	b.Refresh([]string{"A", "C"})
	if total, fresh, next := b.Coverage(20, "A", now); total != 2 || fresh != 1 || !next {
		t.Fatal(total, fresh, next)
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		for i := int64(21); i < 1000; i++ {
			b.Observe("A", i, 0, 1, "second", now)
		}
	})
	for range 1000 {
		b.Refresh([]string{"A"})
		b.Coverage(30, "A", now)
	}
	wg.Wait()
	if b.Relay("A", 999, now) != "second" {
		t.Fatal("lost observation")
	}
	b.Refresh([]string{"C"})
	if b.Relay("A", 999, now) != "" {
		t.Fatal("removed validator")
	}
}
