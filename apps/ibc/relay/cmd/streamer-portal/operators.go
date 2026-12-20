package main

import (
	"encoding/json"
	"errors"
	"os"
	"sort"
	"strings"
)

// Exact chain/address registry claims. Names and memos are not identities.
type operator struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Source string `json:"source"`
}
type assignment struct {
	walletID
	operator
}
type operatorScore struct {
	operator
	participants
}
type directory map[walletID]operator

func readDirectory(file string, known map[string]bool) (directory, error) {
	if file == "" {
		return nil, nil
	}
	raw, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	var rows []assignment
	if len(raw) > 2<<20 || json.Unmarshal(raw, &rows) != nil {
		return nil, errors.New("invalid operator file")
	}
	d := directory{}
	for _, row := range rows {
		if !known[row.Chain] || row.Signer == "" || row.ID == "" || strings.TrimSpace(row.Name) == "" || len(row.Name) > 128 || row.Source == "" {
			return nil, errors.New("invalid operator mapping")
		}
		if prev, ok := d[row.walletID]; ok && prev != row.operator {
			return nil, errors.New("conflicting wallet assignments")
		}
		d[row.walletID] = row.operator
	}
	return d, nil
}
func (a *attribution) creditOperator(d directory, w walletID, ack bool, value *int64) {
	if a.byOwner == nil {
		a.byOwner = map[string]*operatorScore{}
	}
	op, ok := d[w]
	key := "operator/" + op.ID
	if !ok {
		key = "wallet/" + w.Chain + "/" + w.Signer
		op = operator{Name: w.Signer, Source: "Unlisted wallet"}
	}
	if a.byOwner[key] == nil {
		a.byOwner[key] = &operatorScore{operator: op}
	}
	g := a.byOwner[key]
	if g.Source != op.Source {
		g.Source = "SmartStake + operator configuration"
	}
	g.add(w, ack, value)
}
func (a *attribution) finishOperators() {
	a.Operators = []*operatorScore{}
	for _, g := range a.byOwner {
		g.finish()
		a.Operators = append(a.Operators, g)
	}
	sort.Slice(a.Operators, func(i, j int) bool {
		x, y := a.Operators[i], a.Operators[j]
		if x.count() != y.count() {
			return x.count() > y.count()
		}
		if x.Name != y.Name {
			return x.Name < y.Name
		}
		if x.ID != y.ID {
			return x.ID < y.ID
		}
		return x.Chains[0] < y.Chains[0]
	})
	a.byOwner = nil
}
