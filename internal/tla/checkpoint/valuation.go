package checkpoint

import (
	"encoding/json"
	"math/big"
	"strings"
)

const usdcInj = "ibc/E8481AD838C31D4FC12A504B10F9B4E2F830F8818D2735C2FFC707579B5FA60B"

func amount(s string) *big.Rat {
	if len(s) == 0 || len(s) > 80 || strings.Count(s, ".") > 1 || strings.Trim(s, "0123456789.") != "" {
		return nil
	}
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		return nil
	}
	return r
}
func mul(x ...*big.Rat) *big.Rat {
	v := big.NewRat(1, 1)
	for _, a := range x {
		if a == nil {
			return nil
		}
		v.Mul(v, a)
	}
	return v
}
func ratio(x, y *big.Rat) *big.Rat {
	if x == nil || y == nil || y.Sign() <= 0 {
		return nil
	}
	return new(big.Rat).Quo(x, y)
}
func decimal(v *big.Rat) *string {
	if v == nil {
		return nil
	}
	s := v.FloatString(24)
	return &s
}

func stableUSD(p *Pool) *big.Rat {
	pool, ok := pair(p)
	if !ok {
		return nil
	}
	var luna, usd *big.Rat
	for _, a := range pool.Assets {
		switch a.id() {
		case "native:uluna":
			luna = amount(a.Amount)
		case "native:" + usdcInj:
			usd = amount(a.Amount)
		}
	}
	return ratio(usd, luna)
}

func weights(g *Group) map[string]*big.Rat {
	var rows []struct {
		Asset        asset
		Distribution string
	}
	if json.Unmarshal(g.Distribution, &rows) != nil {
		return nil
	}
	result := map[string]*big.Rat{}
	sum := new(big.Rat)
	for _, row := range rows {
		id := row.Asset.id()
		n := amount(row.Distribution)
		if g.Pools[id] == nil || result[id] != nil || n == nil {
			return nil
		}
		result[id] = n
		sum.Add(sum, n)
	}
	if sum.Cmp(big.NewRat(1, 1)) > 0 {
		return nil
	}
	return result
}

// Use only observed callback amounts for this connector's own receipt.
// Convert at the end-of-window backing ratio. This is a run rate, not a claim.
func weekly(g *Group, callbacks []string, seconds int64) *big.Rat {
	var cfg struct {
		Denom  string `json:"zasset_denom"`
		Reward string `json:"reward_denom"`
	}
	var state struct {
		Backing string `json:"share_exchange_rate"`
		LST     string `json:"last_exchange_rate"`
	}
	if seconds <= 0 || len(callbacks) == 0 || json.Unmarshal(g.Connector, &cfg) != nil || cfg.Denom == "" || cfg.Reward != "uluna" || json.Unmarshal(g.ConnectorState, &state) != nil {
		return nil
	}
	total := new(big.Int)
	for _, reward := range callbacks {
		raw, ok := strings.CutPrefix(reward, "native:"+cfg.Denom+":")
		if !ok {
			return nil
		}
		n, e := number(raw)
		if e != nil {
			return nil
		}
		total.Add(total, n)
	}
	return mul(new(big.Rat).SetInt(total), amount(state.Backing), amount(state.LST), big.NewRat(604800, seconds), big.NewRat(1, 1000000))
}

type poolReport struct {
	PriceSource                                                    string
	Total, Unattributed                                            string
	Positions                                                      map[string]Position
	ULunaPerUnit, Weight, EstimatedWeeklyLuna, EstimatedAPRPercent *string
	EstimatedWeeklyLunaByWallet                                    map[string]string
}

func valuePool(p *Pool, q quote, w, budget *big.Rat) (poolReport, error) {
	r, e := Reconcile(p)
	if e != nil {
		return poolReport{}, e
	}
	price := q.price
	reward := mul(w, budget)
	total := amount(p.Total)
	tvl := mul(price, total)
	row := poolReport{PriceSource: q.method, Total: p.Total, Unattributed: r.Unattributed, Positions: r.Positions, Weight: decimal(w), ULunaPerUnit: decimal(price), EstimatedWeeklyLuna: decimal(reward),
		EstimatedAPRPercent: decimal(ratio(mul(reward, big.NewRat(365*100*1000000, 7)), tvl))}
	if reward != nil && total.Sign() > 0 {
		row.EstimatedWeeklyLunaByWallet = map[string]string{}
		for wallet, pos := range r.Positions {
			units := new(big.Rat).Add(amount(pos.Direct), amount(pos.Amplified))
			row.EstimatedWeeklyLunaByWallet[wallet] = mul(reward, ratio(units, total)).FloatString(12)
		}
	}
	return row, nil
}
