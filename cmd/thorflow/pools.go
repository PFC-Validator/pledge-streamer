package main

import "sync"

// These are observations, not prices or trading instructions. Each REST
// response must attest the Comet height, including the optional quote probe.
type pool struct {
	Asset      string `json:"asset"`
	Status     string `json:"status"`
	AssetDepth uint64 `json:"balance_asset,string"`
	RuneDepth  uint64 `json:"balance_rune,string"`
	Decimals   int    `json:"decimals"`
	Halted     bool   `json:"trading_halted"`
}

type state struct {
	Pools                            []pool
	FeeRune                          uint64
	TradeFloor, StableFloor, L1Floor int64
	DynamicL1                        bool
	Reference                        uint64
}

func readPools(s *snapshot) string {
	var p state
	var mimir map[string]int64
	var network struct {
		Fee uint64 `json:"native_tx_fee_rune,string"`
	}
	get := func(path string, dst any) bool { return readAt(*lcd+"/thorchain/"+path, nil, dst, s.Height) == nil }
	var probe struct {
		Output uint64 `json:"expected_amount_out,string"`
	}
	// Same height and read count, no serial network waits. Only accept
	// independently verified responses, including the non-funded probe.
	const quote = "quote/swap?from_asset=BTC~BTC&to_asset=LTC~LTC&amount=100000&streaming_quantity=1&destination=thor1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq4yeyjz"
	var wg sync.WaitGroup
	var ok [4]bool
	for i, task := range [...]struct {
		path string
		dst  any
	}{{"mimir", &mimir}, {"network", &network}, {"pools", &p.Pools}, {quote, &probe}} {
		wg.Go(func() { ok[i] = get(task.path, task.dst) })
	}
	wg.Wait()
	if !ok[0] || !ok[1] || !ok[2] || len(p.Pools) == 0 || network.Fee == 0 {
		return "unavailable"
	}
	active := func(key string) bool { return mimir[key] > 0 && mimir[key] <= s.Height }
	if active("HALTTRADING") || active("HALTTHORCHAIN") || mimir["TRADEACCOUNTSENABLED"] != 1 {
		return "halted"
	}
	for _, k := range []string{"TRADEACCOUNTSSLIPMINBPS", "STABLESLIPMINBPS", "L1SLIPMINBPS"} {
		if b, ok := mimir[k]; !ok || b < 0 || b >= 10000 {
			return "unknown fees"
		}
	}
	p.TradeFloor = mimir["TRADEACCOUNTSSLIPMINBPS"]
	p.StableFloor = mimir["STABLESLIPMINBPS"]
	p.L1Floor = mimir["L1SLIPMINBPS"]
	p.FeeRune = network.Fee
	p.DynamicL1 = mimir["L1DYNAMICFEEENABLED"] > 0
	if ok[3] {
		p.Reference = probe.Output
	}
	s.State = &p
	return "live"
}
