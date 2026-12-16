package main

import (
	"encoding/json"
	"fmt"
	"testing"
)

func TestBurst(t *testing.T) {
	for _, c := range []struct {
		total, failed int
		want          string
	}{
		{0, 0, "[]"}, {9, 9, "[]"}, {10, 4, "[]"}, {11, 5, "[]"},
		{10, 5, `[{"kind":"failure_burst","failed":5,"total":10}]`},
		{12, 8, `[{"kind":"failure_burst","failed":8,"total":12}]`},
	} {
		var in input
		in.Results.Txs = make([]txResult, c.total)
		for i := range c.failed {
			in.Results.Txs[i].Code = 5
		}
		got, err := json.Marshal(observe(in))
		if err != nil || string(got) != fmt.Sprintf(`{"signals":%s}`, c.want) {
			t.Errorf("%d/%d failed: got %s, %v", c.failed, c.total, got, err)
		}
	}
}
