package checkpoint

import (
	"encoding/json"
	"fmt"
	"math/big"
	"testing"
)

func TestValueAndFlow(t *testing.T) {
	p := fixture(1).Groups["stable"].Pools["cw20:lp"]
	p.Pair = "pair"
	pool := func(n int) json.RawMessage {
		return json.RawMessage(fmt.Sprintf(`{"assets":[{"info":{"native_token":{"denom":"uluna"}},"amount":"%d"},{"info":{"native_token":{"denom":"%s"}},"amount":"50"}],"total_share":"200"}`, n, usdcInj))
	}
	p.Reserves = pool(100)
	price, usd := spot(p)
	if price.Cmp(big.NewRat(1, 1)) != 0 || usd.Cmp(big.NewRat(1, 2)) != 0 {
		t.Fatal(price, usd)
	}
	r, err := valuePool(p, amount("0.25"), amount("404"))
	if err != nil || r.EstimatedWeeklyLunaByWallet["direct"] != "60.000000000000" || r.EstimatedWeeklyLunaByWallet["other"] != "40.000000000000" || r.Unattributed != "1" {
		t.Fatal(r, err)
	}
	after := *p
	after.Total = "110"
	after.Reserves = pool(200)
	d := change(p, &after, fixture(1))
	if d.DeltaUnits != "9" || amount(*d.FlowULuna).Cmp(amount("9")) != 0 || amount(*d.RepricingULuna).Cmp(amount("110")) != 0 {
		t.Fatal(d)
	}
	after.Pair = ""
	if p, u := spot(&after); p != nil || u != nil {
		t.Fatal("unpriced asset valued")
	}
}
func TestBudget(t *testing.T) {
	g := &Group{Connector: json.RawMessage(`{"reward_denom":"uluna","zasset_denom":"receipt"}`), ConnectorState: json.RawMessage(`{"share_exchange_rate":"0.5","last_exchange_rate":"3"}`)}
	if v := weekly(g, []string{"native:receipt:1000000"}, 86400); v.Cmp(big.NewRat(21, 2)) != 0 {
		t.Fatal(v)
	}
	for _, s := range []string{"native:other:100", "native:receipt:1e5", "native:receipt:0,other:1"} {
		if weekly(g, []string{s}, 3600) != nil {
			t.Fatal(s)
		}
	}
	if weekly(g, nil, 86400) != nil {
		t.Fatal("missing budget became zero")
	}
}
