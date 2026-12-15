package checkpoint

import (
	"encoding/json"
	"testing"
	"time"
)

func TestRunRate(t *testing.T) {
	g := &Group{Connector: json.RawMessage(`{"reward_denom":"uluna","zasset_denom":"z"}`), ConnectorState: json.RawMessage(`{"share_exchange_rate":"0.5","last_exchange_rate":"2"}`)}
	end := time.Unix(1730070000, 0)
	a := rewardSample{end.Add(-time.Hour), []string{"native:z:9000000"}}
	b := rewardSample{end, []string{"native:z:1000000"}}
	v, w := runRate(g, []rewardSample{a, a, b}, end.Add(time.Minute))
	if v == nil || v.Cmp(amount("168")) != 0 || w.Settlements != 1 {
		t.Fatal(v, w)
	}
	for _, ss := range [][]rewardSample{{a}, {a, a}, {b, a}, {a, {At: end}}, {a, {At: end, Rewards: []string{"native:other:1"}}}} {
		if v, _ := runRate(g, ss, end); v != nil {
			t.Fatal("invalid run rate", ss)
		}
	}
	if v, _ := runRate(g, []rewardSample{a, b}, end.Add(25*time.Hour)); v != nil {
		t.Fatal("stale rate")
	}
}
