package appviews

import (
	"encoding/json"
	"testing"
)

func TestManifest(t *testing.T) {
	if p, err := Load(""); err != nil || p != nil {
		t.Fatal(p, err)
	}
	p, err := Load("../examples/state-views/phoenix.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []Request{p.Queries[0], {Name: "other", Denom: p.Queries[0].Denom}, {Name: "bad", Contract: p.Queries[2].Contract, Msg: json.RawMessage(`{"info":{},"pool":{}}`)}, {Name: "invalid", Denom: "/wrong"}, {Name: "more", Contract: p.Queries[2].Contract, Msg: json.RawMessage(`null`)}} {
		plan := *p
		plan.Queries = append(plan.Queries, q)
		if plan.Validate() == nil {
			t.Error("accepted", q)
		}
	}
}
