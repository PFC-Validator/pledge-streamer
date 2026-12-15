package checkpoint

import (
	"encoding/json"
	"math/big"
	"testing"
	"time"
)

func TestIndependentRewards(t *testing.T) {
	s := fixture(1)
	type row struct {
		Denom  string    `json:"denom"`
		Weight string    `json:"reward_weight"`
		Start  time.Time `json:"reward_start_time"`
	}
	var list []row
	for _, lane := range groups {
		s.Groups[lane].Connector = json.RawMessage(`{"alliance_token_denom":"` + lane + `"}`)
		list = append(list, row{lane, "0.05", s.Time.Add(-time.Second)})
	}
	list = append(list, row{"future", "1", s.Time.Add(time.Hour)}, row{"other", "0.1", s.Time.Add(-time.Hour)})
	s.Alliances, _ = json.Marshal(map[string]any{"alliances": list})
	if v := emission(s, "6760000000"); v == nil || v.Cmp(amount("20")) != 0 {
		t.Fatal(v)
	}
	var samples []settlement
	for i := range 2 {
		x := settlement{height: int64(10 + i), at: s.Time.Add(time.Duration(i-1) * 24 * time.Hour), claims: map[string]*big.Rat{}}
		for _, lane := range groups {
			x.claims[lane] = amount("1000000")
		}
		samples = append(samples, x)
	}
	out := RewardComparison{AsOf: s.Time}
	observed(&out, samples, amount("0.5"))
	if out.Intervals != 1 || amount(*out.ObservedWeeklyUSD).Cmp(amount("14")) != 0 {
		t.Fatal(out)
	}
	delete(samples[1].claims, "stable")
	out = RewardComparison{AsOf: s.Time}
	observed(&out, samples, nil)
	if out.ObservedWeeklyLuna != nil {
		t.Fatal("partial interval accepted")
	}
}
