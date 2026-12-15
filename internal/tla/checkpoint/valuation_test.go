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
	q := prices{}.unit("", p)
	price, usd := q.price, stableUSD(p)
	if price.Cmp(big.NewRat(1, 1)) != 0 || usd.Cmp(big.NewRat(1, 2)) != 0 {
		t.Fatal(price, usd)
	}
	r, err := valuePool(p, q, amount("0.25"), amount("404"))
	if err != nil || r.EstimatedWeeklyLunaByWallet["direct"] != "60.000000000000" || r.EstimatedWeeklyLunaByWallet["other"] != "40.000000000000" || r.Unattributed != "1" {
		t.Fatal(r, err)
	}
	after := *p
	after.Total = "110"
	after.Reserves = pool(200)
	d := change(p, &after, fixture(1), q.price, prices{}.unit("", &after).price)
	if d.DeltaUnits != "9" || amount(*d.FlowULuna).Cmp(amount("9")) != 0 || amount(*d.RepricingULuna).Cmp(amount("110")) != 0 {
		t.Fatal(d)
	}
	after.Pair = ""
	if (prices{}).unit("", &after).price != nil || stableUSD(&after) != nil {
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

func TestMarketPrices(t *testing.T) {
	lp := func(pair, x, y, a, b string) *Pool {
		return &Pool{Pair: pair, Reserves: json.RawMessage(fmt.Sprintf(`{"assets":[{"info":{"native_token":{"denom":"%s"}},"amount":"%s"},{"info":{"native_token":{"denom":"%s"}},"amount":"%s"}],"total_share":"100"}`, x, a, y, b))}
	}
	pools := map[string]*Pool{
		"tiny":  lp("a", "uluna", "a", "1", "2"),
		"deep":  lp("b", "a", "uluna", "10", "100"),
		"other": lp("c", "b", "uluna", "4", "80"),
		"usdc":  lp("d", usdcInj, "uluna", "1", "40"),
	}
	book := markets(Checkpoint{Groups: map[string]*Group{"stable": {Pools: pools}}})
	for _, tc := range []struct {
		p             *Pool
		price, method string
	}{
		{lp("x", "a", "b", "100", "100"), "30", "two_markets:b,c"},
		{lp("x", "b", "unknown", "100", "300"), "40", "one_market_equal_value:c"},
		{lp("x", "a", "other", "0", "3"), "", ""},
		{lp("x", "c", "d", "1", "3"), "", ""},
		{lp("x", "a", "a", "1", "3"), "", ""},
	} {
		q := book.unit("", tc.p)
		if q.method != tc.method || (tc.price == "" && q.price != nil) || (tc.price != "" && (q.price == nil || q.price.Cmp(amount(tc.price)) != 0)) {
			t.Fatal(q)
		}
	}
	v := &Pool{SingleAsset: &SingleAsset{Kind: "creda_v_supply", Source: creda, Custody: "1", Supply: "2", State: json.RawMessage(fmt.Sprintf(`{"info":{"native":"%s"},"supply_index":"1.25","supply_vtotal":"2","vproxy_addr":"%s"}`, usdcInj, vcaUSDC[5:]))}}
	if q := book.unit(vcaUSDC, v); q.price == nil || q.price.Cmp(amount("50")) != 0 {
		t.Fatal(q)
	}
	if book.unit(vcaWBTC, v).price != nil {
		t.Fatal("wrong Creda proxy accepted")
	}
}
