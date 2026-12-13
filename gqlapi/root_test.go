package gqlapi

import (
	"context"
	"encoding/json"
	graphql "github.com/graph-gophers/graphql-go"
	"testing"
	"time"
)

func TestTypedFeed(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	root, schema, err := New(nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		query, want string
		push        func()
	}{
		{"blocks { height txCount }", `{"blocks":{"height":123,"txCount":2}}`, func() { root.PublishBlock(&Block{Height: 123, TxCount: 2}) }},
		{"transactions { hash code }", `{"transactions":{"hash":"AB","code":"5"}}`, func() { root.PublishTransaction(&Transaction{Hash: "AB", Code: "5"}) }},
		{`contractEvents(contract:"match") { contract attributes { key value } }`, `{"contractEvents":{"contract":"match","attributes":[{"key":"_contract_address","value":"match"}]}}`, func() {
			root.PublishEvent(ContractFrom(123, "AB", 0, 0, "wasm", []Attribute{{"_contract_address", "other"}}))
			root.PublishEvent(ContractFrom(123, "AB", 0, 1, "wasm", []Attribute{{"_contract_address", "match"}}))
		}},
		{"mempool { hash tentative txBase64 }", `{"mempool":{"hash":"AB","tentative":true,"txBase64":"AQ=="}}`, func() { root.PublishArrival(&MempoolArrival{Hash: "AB", Tentative: true, TxBase64: "AQ=="}) }},
	} {
		ch, err := schema.Subscribe(ctx, "subscription { "+test.query+" }", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		test.push()
		select {
		case v := <-ch:
			res, ok := v.(*graphql.Response)
			if !ok || len(res.Errors) != 0 || string(res.Data) != test.want {
				b, _ := json.Marshal(v)
				t.Fatalf("%s: %s", test.query, b)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("no event", test.query)
		}
	}
}
func TestSlowConsumerCloses(t *testing.T) {
	var s stream[Block]
	ch, err := s.subscribe(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i <= cap(ch); i++ {
		s.publish(&Block{})
	}
	if s.active() {
		t.Fatal("blocked subscriber retained")
	}
	for range ch {
	}
}
