package main

import (
	"encoding/json"
	"os"
	"testing"
)

func TestExactOperatorWallets(t *testing.T) {
	file := t.TempDir() + "/registry"
	w := walletID{"a", "addr"}
	w2 := walletID{"b", "other"}
	unknown := walletID{"b", "addr"}
	op := operator{"owner", "Example", "SmartStake"}
	rows := []assignment{{w, op}, {w2, op}}
	put := func() {
		b, _ := json.Marshal(rows)
		if e := os.WriteFile(file, b, 0600); e != nil {
			t.Fatal(e)
		}
	}
	put()
	known := map[string]bool{"a": true, "b": true}
	d, e := readDirectory(file, known)
	if e != nil {
		t.Fatal(e)
	}
	var a attribution
	for _, v := range []walletID{w, w2, unknown} {
		a.creditOperator(d, v, false, nil)
		a.credit(packetPath{}, v, groupKey{fallback: v}, "Unknown", false, false, nil)
	}
	a.finalize()
	if a.Active != 2 || len(a.Operators) != 2 || a.Operators[0].Receive.Count != 2 || a.Operators[1].ID != "" {
		t.Fatal("wrong owner or chain")
	}
	rows = append(rows, assignment{w, operator{"other", "Other", "SmartStake"}})
	put()
	if _, err := readDirectory(file, known); err == nil {
		t.Fatal("ambiguous assignment")
	}
}
