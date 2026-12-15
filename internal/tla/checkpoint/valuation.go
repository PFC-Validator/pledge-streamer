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

// Indicative two-sided spot valuation only. Never apply the LP formula
// to an unpriced standalone token or infer its decimals from its symbol.
func spot(p *Pool) (unit, usd *big.Rat) {
	var pool struct {
		Assets []struct {
			Info struct {
				Native struct{ Denom string } `json:"native_token"`
			}
			Amount string
		}
		Supply string `json:"total_share"`
	}
	if p.Pair == "" || json.Unmarshal(p.Reserves, &pool) != nil || len(pool.Assets) != 2 {
		return
	}
	var luna, usdc *big.Rat
	for _, a := range pool.Assets {
		n, e := number(a.Amount)
		if e != nil || n.Sign() == 0 {
			return nil, nil
		}
		switch a.Info.Native.Denom {
		case "uluna":
			luna = amount(a.Amount)
		case usdcInj:
			usdc = amount(a.Amount)
		}
	}
	return ratio(mul(luna, big.NewRat(2, 1)), amount(pool.Supply)), ratio(usdc, luna)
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
	Total, Unattributed                                            string
	Positions                                                      map[string]Position
	ULunaPerUnit, Weight, EstimatedWeeklyLuna, EstimatedAPRPercent *string
	EstimatedWeeklyLunaByWallet                                    map[string]string
}

func valuePool(p *Pool, w, budget *big.Rat) (poolReport, error) {
	r, e := Reconcile(p)
	if e != nil {
		return poolReport{}, e
	}
	price, _ := spot(p)
	reward := mul(w, budget)
	total := amount(p.Total)
	tvl := mul(price, total)
	row := poolReport{Total: p.Total, Unattributed: r.Unattributed, Positions: r.Positions, Weight: decimal(w), ULunaPerUnit: decimal(price), EstimatedWeeklyLuna: decimal(reward),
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
