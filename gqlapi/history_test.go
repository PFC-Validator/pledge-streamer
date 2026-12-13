package gqlapi

import (
	"encoding/json"
	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"strings"
	"testing"
	"time"
)

func TestHistoryFilters(t *testing.T) {
	s := func(v string) *string { return &v }
	for _, a := range []TransactionArgs{{Address: s(" ")}, {Role: s("sender")}, {Address: s("alice"), Role: s("foo")}, {Before: s("1:2:3")}, {Before: s("1:-1")}, {Before: s("01:1")}, {From: s("2025")}, {From: s("2026-01-01T00:00:00Z"), Until: s("2026-01-01T00:00:00Z")}} {
		if _, err := a.filter(1); err == nil {
			t.Fatal("expected filter error", a)
		}
	}
}
func TestHistoryAndDetails(t *testing.T) {
	db, id, lane := fixtureDB(t)
	ts := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	b := store.Block{Height: 1, Hash: lane.AnchorHash, Time: ts, Header: json.RawMessage(`{"chain_id":"fixture"}`), Results: json.RawMessage(eventFixture), Transactions: []store.Transaction{
		{Raw: []byte("abc"), Memo: "test", Messages: []store.Message{
			{TypeURL: "/test.A", Sender: "alice", ContractAddress: "update", Body: json.RawMessage(`{"value":"789"}`)},
			{TypeURL: "/test.B", Sender: "bob", ContractAddress: "other", Body: json.RawMessage(`{"value":2}`)}}},
		{Raw: []byte("def"), Code: 5, Messages: []store.Message{{TypeURL: "/test.C", Sender: "alice"}}}}}
	if err := db.WriteBlocks(t.Context(), id, []store.Block{b}); err != nil {
		t.Fatal(err)
	}
	_, schema, err := New(db.Pool(), id)
	if err != nil {
		t.Fatal(err)
	}
	query := func(q string) string {
		res := schema.Exec(t.Context(), q, "", nil)
		if len(res.Errors) != 0 {
			t.Fatalf("%v: %s", res.Errors, res.Data)
		}
		return string(res.Data)
	}
	data := query(`query {
  block { header txs blockResults lastCommit }
  accountActivity(address:"alice" role:"sender" limit:1) {items {code roles cursor} next}
  transactionHistory(address:"alice" role:"sender" before:"1:1" from:"2026-12-01T00:00:00Z" until:"2026-12-01T01:00:00Z") {
    next items { hash rawTx result memo blockTime roles messages { index typeUrl sender contractAddress body } }
  }
  wrong:transactions(address:"bob" role:"sender" contract:"update"){index}
  ok:transactions(sender:"alice" contract:"update" messageType:"/test.A" success:true){index}
  failed:transactions(success:false){index}
 }`)
	for _, part := range []string{`"txs":["YWJj","ZGVm"]`, `"lastCommit":null`, `"next":"1:1"`, `"cursor":"1:1"`, `"roles":["sender"]`, `"memo":"test"`, `"rawTx":"YWJj"`, `"contractAddress":"update"`, `"typeUrl":"/test.B"`, `"wrong":[]`, `"ok":[{"index":0}]`, `"failed":[{"index":1}]`, `"blockTime":"2026-12-01T00:00:00Z"`, `"result":"{`, `"body":"{`, `"header":"{`} {
		if !strings.Contains(data, part) {
			t.Errorf("missing %s in %s", part, data)
		}
	}
}
