package checkpoint

import (
	"encoding/json"
	"math/big"
)

// All values are atomic units of uluna per atomic token. No token decimal
// conversion is needed for ratios of raw reserves at the same block.
type quote struct {
	price  *big.Rat
	method string
}
type market struct {
	source      string
	luna, price *big.Rat
}
type prices map[string]market

type leg struct {
	Amount string
	Info   struct {
		Native struct{ Denom string } `json:"native_token"`
		Token  struct {
			Address string `json:"contract_addr"`
		} `json:"token"`
	}
}

func (a leg) id() string {
	return (asset{Native: a.Info.Native.Denom, CW20: a.Info.Token.Address}).id()
}

type pairState struct {
	Assets []leg
	Supply string `json:"total_share"`
}

func pair(p *Pool) (pairState, bool) {
	var r pairState
	if p.Pair == "" || json.Unmarshal(p.Reserves, &r) != nil || len(r.Assets) != 2 || r.Assets[0].id() == r.Assets[1].id() {
		return r, false
	}
	for _, a := range r.Assets {
		n, e := number(a.Amount)
		if e != nil || n.Sign() == 0 || a.id() == "" {
			return r, false
		}
	}
	n, e := number(r.Supply)
	return r, e == nil && n.Sign() > 0
}

// Only direct LUNA markets may price a second pool. Prefer the largest
// LUNA reserve, then contract address, independent of Go map ordering.
func markets(s Checkpoint) prices {
	book := prices{}
	for _, g := range s.Groups {
		for _, p := range g.Pools {
			r, ok := pair(p)
			if !ok {
				continue
			}
			for i, a := range r.Assets {
				if a.id() != "native:uluna" {
					continue
				}
				other := r.Assets[1-i]
				id := other.id()
				n := amount(a.Amount)
				old, exists := book[id]
				if !exists || n.Cmp(old.luna) > 0 || n.Cmp(old.luna) == 0 && p.Pair < old.source {
					book[id] = market{p.Pair, n, ratio(n, amount(other.Amount))}
				}
			}
		}
	}
	return book
}

func (book prices) unit(id string, p *Pool) quote {
	if single := p.SingleAsset; single != nil {
		if single.Kind != "creda_v_supply" || single.validate(id) != nil {
			return quote{}
		}
		var state struct {
			Index string `json:"supply_index"`
		}
		if json.Unmarshal(single.State, &state) != nil {
			return quote{}
		}
		base, ok := book["native:"+credaDenom(id)]
		if !ok {
			return quote{}
		}
		return quote{mul(base.price, amount(state.Index)), "creda_supply_index:" + base.source}
	}
	r, ok := pair(p)
	if !ok {
		return quote{}
	}
	for _, a := range r.Assets {
		if a.id() == "native:uluna" {
			return quote{ratio(mul(amount(a.Amount), big.NewRat(2, 1)), amount(r.Supply)), "luna_reserve:" + p.Pair}
		}
	}
	// For two quoted legs use both independent prices. With one quoted
	// leg use the same equal-value assumption as direct LUNA LPs.
	var values [2]*big.Rat
	var sources [2]string
	for i, a := range r.Assets {
		if m, ok := book[a.id()]; ok {
			values[i] = mul(amount(a.Amount), m.price)
			sources[i] = m.source
		}
	}
	if values[0] != nil && values[1] != nil {
		return quote{ratio(new(big.Rat).Add(values[0], values[1]), amount(r.Supply)), "two_markets:" + sources[0] + "," + sources[1]}
	}
	for i, v := range values {
		if v != nil {
			return quote{ratio(mul(v, big.NewRat(2, 1)), amount(r.Supply)), "one_market_equal_value:" + sources[i]}
		}
	}
	return quote{}
}
