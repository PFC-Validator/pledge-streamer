package checkpoint

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"
)

func Compare(s Checkpoint, path string, w io.Writer) error {
	raw, e := os.ReadFile(path)
	if e != nil {
		return e
	}
	var doc struct {
		CapturedAt time.Time
		Pools      []struct {
			Key, Bucket string
			Total       string `json:"total_lp"`
			Holders     []struct{ A, LP string }
		}
	}
	if json.Unmarshal(raw, &doc) != nil || doc.CapturedAt.IsZero() || len(doc.Pools) == 0 {
		return errors.New("invalid published current.json")
	}
	fmt.Fprintf(w, "observed=%s published=%s height=%d\n", s.Time.UTC().Format(time.RFC3339Nano), doc.CapturedAt.UTC().Format(time.RFC3339Nano), s.Height)
	seen := map[*Pool]bool{}
	for _, row := range doc.Pools {
		g := s.Groups[row.Bucket]
		if g == nil || g.Pools[row.Key] == nil {
			fmt.Fprintf(w, "published-only %s %s\n", row.Bucket, row.Key)
			continue
		}
		p := g.Pools[row.Key]
		if seen[p] {
			return errors.New("duplicate published pool")
		}
		seen[p] = true
		result, e := Reconcile(p)
		if e != nil {
			return e
		}
		total, e := number(p.Total)
		if e != nil {
			return e
		}
		ref, e := number(row.Total)
		if e != nil {
			return e
		}
		changed := 0
		for _, h := range row.Holders {
			x, exists := result.Positions[h.A]
			if !exists {
				changed++
				continue
			}
			a, _ := number(x.Direct)
			b, _ := number(x.Amplified)
			if a.Add(a, b).String() != h.LP {
				changed++
			}
			delete(result.Positions, h.A)
		}
		fmt.Fprintf(w, "%s %s delta_lp=%s holder_differences=%d residual=%s\n", row.Bucket, row.Key, total.Sub(total, ref), changed+len(result.Positions), result.Unattributed)
	}
	for name, g := range s.Groups {
		for id, p := range g.Pools {
			if !seen[p] {
				fmt.Fprintf(w, "chain-only %s %s\n", name, id)
			}
		}
	}
	return nil
}
