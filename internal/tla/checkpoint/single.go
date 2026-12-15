package checkpoint

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
)

// Phoenix staking accepts both LP shares and standalone assets. Choose a
// protocol from the exact identity, never from a failed pair query.
const (
	creda   = "terra1y6hfmr3lxxj6srduhlfz96x7sga2984pr757a0nrfuqxa9rqxapqcjv4zz"
	vcaUSDC = "cw20:terra1eu2q29k5nnvwzjf6x89rzccevd442304793xp7xqt4f9t9kz6c8qczfd65"
	vcaWBTC = "cw20:terra1jjvy4s4tyw3ym6s3wk896up6jthvha9vtwaetah3z33sd788lttswhrcpc"
	capaHub = "terra186rpfczl7l2kugdsqqedegl4es4hp624phfc7ddy8my02a4e8lgq5rlx7y"
	ampCAPA = "native:factory/" + capaHub + "/ampCAPA"
)

// SingleAsset describes the staked token, separately from any compounder
// receipt in Pool.Denom. Custody can include fees and is not user stake.
type SingleAsset struct {
	Kind, Custody, Supply string
	Source                string `json:",omitempty"`
	State                 json.RawMessage
}

func singleKind(id string) string {
	switch id {
	case vcaUSDC, vcaWBTC:
		return "creda_v_supply"
	case ampCAPA:
		return "eris_stake"
	}
	if strings.HasPrefix(id, "native:ibc/") {
		return "ibc_voucher"
	}
	return ""
}

func (c *client) observeAsset(g *Group, id string, p *Pool) error {
	a := &SingleAsset{Kind: singleKind(id)}
	if a.Kind == "" {
		return c.reserves(id, p)
	}
	if err := c.readSingle(g.Contract, id, a); err != nil {
		return err
	}
	if err := a.validate(id); err != nil {
		return err
	}
	p.SingleAsset = a
	return nil
}

func (c *client) readSingle(staker, id string, a *SingleAsset) error {
	if a.Kind == "creda_v_supply" {
		return c.credaSupply(staker, id, a)
	}
	denom := strings.TrimPrefix(id, "native:")
	if err := c.bankToken(staker, denom, a); err != nil {
		return err
	}
	if a.Kind == "eris_stake" {
		a.Source = capaHub
		return c.smart(capaHub, `{"state":{}}`, &a.State)
	}
	hash := strings.TrimPrefix(denom, "ibc/")
	if len(hash) != 64 {
		return errors.New("invalid IBC hash")
	}
	var r struct {
		Trace json.RawMessage `json:"denom_trace"`
	}
	if err := c.get("/ibc/apps/transfer/v1/denom_traces/"+url.PathEscape(hash), &r); err != nil {
		return err
	}
	a.State = r.Trace
	return nil
}

func (c *client) bankToken(staker, denom string, a *SingleAsset) error {
	type coin struct{ Denom, Amount string }
	var bal struct{ Balance coin }
	var supply struct{ Amount coin }
	suffix := "?denom=" + url.QueryEscape(denom)
	if err := c.get("/cosmos/bank/v1beta1/balances/"+staker+"/by_denom"+suffix, &bal); err != nil {
		return err
	}
	if err := c.get("/cosmos/bank/v1beta1/supply/by_denom"+suffix, &supply); err != nil {
		return err
	}
	if bal.Balance.Denom != denom || supply.Amount.Denom != denom {
		return errors.New("wrong bank asset")
	}
	a.Custody, a.Supply = bal.Balance.Amount, supply.Amount.Amount
	return nil
}

func (c *client) credaSupply(staker, id string, a *SingleAsset) error {
	token := strings.TrimPrefix(id, "cw20:")
	var info struct {
		Supply string `json:"total_supply"`
	}
	var bal struct{ Balance string }
	if err := c.smart(token, `{"token_info":{}}`, &info); err != nil {
		return err
	}
	if err := c.smart(token, fmt.Sprintf(`{"balance":{"address":%q}}`, staker), &bal); err != nil {
		return err
	}
	a.Custody, a.Supply = bal.Balance, info.Supply
	a.Source = creda
	denom := credaDenom(id)
	return c.smart(creda, fmt.Sprintf(`{"asset_state":{"info":{"native":%q}}}`, denom), &a.State)
}

func credaDenom(id string) string {
	switch id {
	case vcaUSDC:
		return "ibc/E8481AD838C31D4FC12A504B10F9B4E2F830F8818D2735C2FFC707579B5FA60B"
	case vcaWBTC:
		return "ibc/88386AC48152D48B34B082648DF836F975506F0B57DBBFC10A54213B1BF484CB"
	}
	return ""
}

var ratePattern = regexp.MustCompile(`^(0|[1-9][0-9]{0,47})([.][0-9]{1,18})?$`)

func positiveRate(value string) bool {
	return ratePattern.MatchString(value) && strings.Trim(value, "0.") != ""
}

func (a *SingleAsset) validate(id string) error {
	held, e := number(a.Custody)
	supply, f := number(a.Supply)
	if e != nil || f != nil || held.Cmp(supply) > 0 || a.Kind != singleKind(id) {
		return errors.New("invalid single asset identity or amounts")
	}
	switch a.Kind {
	case "creda_v_supply":
		var state struct {
			Info  asset
			Proxy string `json:"vproxy_addr"`
			Index string `json:"supply_index"`
			Total string `json:"supply_vtotal"`
		}
		if json.Unmarshal(a.State, &state) != nil || a.Source != creda || state.Info.id() != "native:"+credaDenom(id) || "cw20:"+state.Proxy != id || !positiveRate(state.Index) {
			return errors.New("mismatched Creda supply market")
		}
		_, err := number(state.Total)
		return err
	case "eris_stake":
		var state struct {
			Stake   string `json:"total_ustake"`
			Backing string `json:"total_utoken"`
			Rate    string `json:"exchange_rate"`
		}
		if json.Unmarshal(a.State, &state) != nil || a.Source != capaHub || state.Stake != a.Supply || !positiveRate(state.Rate) {
			return errors.New("mismatched Eris staking state")
		}
		_, err := number(state.Backing)
		return err
	case "ibc_voucher":
		var trace struct {
			Path string
			Base string `json:"base_denom"`
		}
		if json.Unmarshal(a.State, &trace) != nil || a.Source != "" || trace.Path == "" || trace.Base == "" || fmt.Sprintf("native:ibc/%X", sha256.Sum256([]byte(trace.Path+"/"+trace.Base))) != id {
			return errors.New("mismatched IBC denom trace")
		}
		return nil
	}
	return errors.New("unknown single asset")
}
