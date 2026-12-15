package checkpoint

import (
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
)

type Position struct{ Direct, Amplified string }
type Result struct {
	Positions                map[string]Position
	Compounder, Unattributed string
}

func number(s string) (*big.Int, error) {
	if len(s) > 48 || s == "" {
		return nil, errors.New("missing or oversized integer")
	}
	n, ok := new(big.Int).SetString(s, 10)
	if !ok || n.Sign() < 0 || n.String() != s {
		return nil, errors.New("invalid unsigned amount")
	}
	return n, nil
}

// Reconcile converts staking shares into integer LP units, then replaces
// the compounder's own position with its amp holders exactly once.
func Reconcile(p *Pool) (Result, error) {
	r := Result{Positions: map[string]Position{}, Compounder: "0"}
	total, e := number(p.Total)
	if e != nil {
		return r, e
	}
	shares, e := number(p.Shares)
	if e != nil {
		return r, e
	}
	residual := new(big.Int).Set(total)
	credit := func(owner string, amount *big.Int, amp bool) {
		pos, ok := r.Positions[owner]
		if !ok {
			pos = Position{"0", "0"}
		}
		if amp {
			pos.Amplified = amount.String()
		} else {
			pos.Direct = amount.String()
		}
		r.Positions[owner] = pos
		residual.Sub(residual, amount)
	}
	count := new(big.Int)
	underlying := new(big.Int)
	for owner, raw := range p.Stake {
		n, e := number(raw)
		if e != nil {
			return r, e
		}
		count.Add(count, n)
		if n.Sign() == 0 {
			continue
		}
		if shares.Sign() == 0 {
			return r, errors.New("stake with zero total shares")
		}
		lp := new(big.Int).Quo(new(big.Int).Mul(total, n), shares)
		if owner == Compounder {
			underlying = lp
			r.Compounder = lp.String()
		} else {
			credit(owner, lp, false)
		}
	}
	if count.Cmp(shares) != 0 {
		return r, fmt.Errorf("stake shares %s do not match %s", count, shares)
	}
	if p.Denom != "" {
		supply, e := number(p.Supply)
		if e != nil {
			return r, e
		}
		amount := new(big.Int)
		for owner, raw := range p.Owners {
			n, e := number(raw)
			if e != nil {
				return r, e
			}
			amount.Add(amount, n)
			if n.Sign() == 0 || owner == Compounder {
				continue
			}
			if supply.Sign() == 0 {
				return r, errors.New("holders with zero amp supply")
			}
			credit(owner, new(big.Int).Quo(new(big.Int).Mul(underlying, n), supply), true)
		}
		if amount.Cmp(supply) != 0 {
			return r, fmt.Errorf("owner units %s do not match amp supply %s", amount, supply)
		}
	}
	if residual.Sign() < 0 {
		return r, errors.New("LP over-allocation")
	}
	r.Unattributed = residual.String()
	return r, nil
}
func (s Checkpoint) Validate() error {
	if _, err := hex.DecodeString(s.Hash); err != nil {
		return errors.New("invalid checkpoint hash")
	}
	if s.Height < 1 || len(s.Hash) != 64 || s.Time.IsZero() || len(s.Groups) != 4 {
		return errors.New("incomplete Phoenix checkpoint")
	}
	for _, name := range groups {
		g := s.Groups[name]
		if g == nil || g.Contract == "" || s.Registry["ASSET_STAKING__"+name] != g.Contract || len(g.Pools) == 0 {
			return fmt.Errorf("incomplete %s registry", name)
		}
		for id, p := range g.Pools {
			if p == nil {
				return errors.New("missing pool")
			}
			if _, e := Reconcile(p); e != nil {
				return fmt.Errorf("%s %s: %w", name, id, e)
			}
		}
	}
	return nil
}
