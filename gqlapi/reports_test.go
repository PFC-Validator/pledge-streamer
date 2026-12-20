package gqlapi

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/store"
)

func TestReportBounds(t *testing.T) {
	r := (&Root{id: 1}).Query()
	ctx := t.Context()
	for _, args := range []transfersArgs{
		{Address: " "}, {Address: "bad\x00address"}, {Address: strings.Repeat("a", 1025)},
		{Address: "alice", Direction: new("both")}, {Address: "a", Counterparty: new("")},
		{Address: "a", Limit: new(int32(0))}, {Address: "a", Limit: new(int32(201))},
		{Address: "a", Height: new(int32(2)), MaxHeight: new(int32(3))},
		{Address: "a", MinHeight: new(int32(3)), MaxHeight: new(int32(2))},
		{Address: "a", MinHeight: new(int32(0))},
		{Address: "a", From: new("2026-01-01")}, {Address: "a", Until: new("2026-01-01T00:00:00.1234567Z")},
		{Address: "a", From: new("2026-01-01T00:00:00Z"), Until: new("2025-12-31T23:00:00-01:00")},
		{Address: "a", Before: new("a:2:3")}, {Address: "a", Before: new("1:2")},
		{Address: "a", Before: new("2:1:-1")}, {Address: "a", Before: new("0:0:0")},
	} {
		if _, err := r.Transfers(ctx, args); err == nil {
			t.Fatalf("accepted invalid transfer filter %+v", args)
		}
	}
	for _, args := range []totalsArgs{
		{Address: "alice"}, {Address: "alice", Direction: "in", GroupBy: new("address")},
		{Address: "alice", Direction: "out", After: new("=bad")},
		{Address: "alice", Direction: "out", After: new(base64.RawURLEncoding.EncodeToString([]byte(`["a"]`)))},
	} {
		if _, err := r.TransferTotals(ctx, args); err == nil {
			t.Fatal(args)
		}
	}
	for _, args := range []cohortsArgs{
		{Contract: ""}, {Contract: "app", SenderKind: new("unknown")}, {Contract: "app", MaxHeight: new(int32(-1))},
	} {
		if _, err := r.ContractCohorts(ctx, args); err == nil {
			t.Fatal(args)
		}
	}
}

func TestPostgresGraphQLReports(t *testing.T) {
	db, id, lane := fixtureLane(t, "phoenix-1", "phoenix-1")
	ctx := t.Context()
	// Exercise the production projection, across two UTC month partitions.
	stamp := time.Date(2026, 11, 30, 23, 59, 59, 0, time.UTC)
	const execute = "/cosmwasm.wasm.v1.MsgExecuteContract"
	msg := func(sender string) store.Message {
		return store.Message{TypeURL: execute, Sender: sender, ContractAddress: "app"}
	}
	event := func(from, to, amount string) string {
		return fmt.Sprintf(`{"type":"transfer","attributes":[{"key":"sender","value":%q},{"key":"recipient","value":%q},{"key":"amount","value":%q}]}`, from, to, amount)
	}
	b1 := store.Block{Height: 1, Time: stamp, Hash: lane.AnchorHash, Header: json.RawMessage(`{"chain_id":"phoenix-1"}`),
		Transactions: []store.Transaction{
			{Raw: []byte("old"), Messages: []store.Message{msg("repeat")}},
			{Raw: []byte("failed"), Code: 4, Messages: []store.Message{msg("failed")}},
		},
		Results: json.RawMessage(`{"txs_results":[{"code":0,"events":[` + event("alice", "bob", "9223372036854775808utest") + `]},
 {"code":4,"events":[` + event("alice", "bob", "777utest") + `]}]}`)}
	b2 := store.Block{Height: 2, Time: stamp.Add(time.Second), Hash: strings.Repeat("b", 64), ParentHash: b1.Hash, Header: json.RawMessage(`{"chain_id":"phoenix-1"}`),
		Transactions: []store.Transaction{
			{Raw: []byte("new"), Messages: []store.Message{msg("repeat"), msg("terra1" + strings.Repeat("q", 38)), msg("another"),
				{TypeURL: "/cosmwasm.wasm.v1.MsgMigrateContract", Sender: "ignored", ContractAddress: "app"}}},
			{Raw: []byte("other")},
		},
		Results: json.RawMessage(`{"txs_results":[{"code":0,"events":[` +
			strings.Join([]string{event("alice", "bob", "11utest"), event("alice", "bob", "4utest"), event("alice", "alice", "3utest"), event("carol", "alice", "6uusd")}, ",") +
			`]}, {"code":0,"events":[` + event("alice", "dan", "8utest") + `]}]}`)}
	if err := db.WriteBlocks(ctx, id, []store.Block{b1, b2}); err != nil {
		t.Fatal(err)
	}
	lane.Incarnation++
	other, err := db.EnsureLane(ctx, lane)
	if err != nil {
		t.Fatal(err)
	}
	b1.Transactions[0].Messages = []store.Message{msg("another-fork")}
	if err := db.WriteBlocks(ctx, other, []store.Block{b1}); err != nil {
		t.Fatal(err)
	}
	root, schema, err := New(db.Pool(), id)
	if err != nil {
		t.Fatal(err)
	}
	query := `{
 transfers(address:"alice",limit:2) { items {height txIndex transferIndex eventIndex blockTime hash sender recipient denom amount direction} next }
 transferTotals(address:"alice",direction:"out",limit:1){ items {group denom amount transferCount txCount firstTime lastTime} next }
 contractCohorts(contract:"app", from:"2026-12-01T01:00:00+01:00") {contract scope uniqueSenders cohorts {month senders}}
 }`
	resp := schema.Exec(ctx, query, "", nil)
	if len(resp.Errors) > 0 {
		t.Fatal(resp.Errors)
	}
	var result struct {
		Transfers       reportPage[Transfer]
		TransferTotals  reportPage[TransferTotal]
		ContractCohorts ContractCohorts
	}
	if err := json.Unmarshal(resp.Data, &result); err != nil {
		t.Fatal(err)
	}
	list := result.Transfers
	if len(list.Items) != 2 || list.Next != "2:0:3" || list.Items[0].Recipient != "dan" || list.Items[1].Direction != "in" ||
		list.Items[1].EventIndex != 3 || len(list.Items[1].Hash) != 64 || list.Items[1].BlockTime != "2026-12-01T00:00:00Z" {
		t.Fatal(list)
	}
	totals := result.TransferTotals
	if len(totals.Items) != 1 || totals.Items[0].Amount != "9223372036854775808" || totals.Items[0].Group != "2026-11" ||
		totals.Next != base64.RawURLEncoding.EncodeToString([]byte(`["2026-11","utest"]`)) {
		t.Fatal(totals)
	}
	cohorts := result.ContractCohorts
	if cohorts.Contract != "app" || cohorts.UniqueSenders != 2 || len(cohorts.Cohorts) != 1 || cohorts.Cohorts[0] != (ContractCohort{"2026-12", 2}) {
		t.Fatal(cohorts)
	}
	r := root.Query()
	page, err := r.Transfers(ctx, transfersArgs{Address: "alice", Before: &list.Next})
	if err != nil || len(page.Items) != 4 || page.Next != "" || page.Items[0].Direction != "self" || page.Items[3].Height != 1 {
		t.Fatal(page, err)
	}
	inc, err := r.Transfers(ctx, transfersArgs{Address: "alice", Height: new(int32(2)), Direction: new("in"), Counterparty: new("carol"), Denom: new("uusd")})
	if err != nil || len(inc.Items) != 1 || inc.Items[0].Amount != "6" {
		t.Fatal(inc, err)
	}
	next, err := r.TransferTotals(ctx, totalsArgs{Address: "alice", Direction: "out", After: &totals.Next, MinHeight: new(int32(1)), MaxHeight: new(int32(2))})
	if err != nil || len(next.Items) != 1 || next.Next != "" || next.Items[0].Amount != "23" || next.Items[0].TransferCount != 3 || next.Items[0].TxCount != 2 {
		t.Fatal(next, err)
	}
	parties, err := r.TransferTotals(ctx, totalsArgs{Address: "alice", Direction: "out", GroupBy: new("counterparty"), From: new("2026-12-01T00:00:00Z"), Until: new("2027-01-01T00:00:00Z")})
	if err != nil || len(parties.Items) != 2 || parties.Items[0].Group != "bob" || parties.Items[0].Amount != "15" || parties.Items[1].Group != "dan" {
		t.Fatal(parties, err)
	}
	first, err := r.ContractCohorts(ctx, cohortsArgs{Contract: "app", Until: new("2026-12-01T00:00:00Z"), MaxHeight: new(int32(1))})
	if err != nil || first.UniqueSenders != 1 || first.Cohorts[0].Month != "2026-11" {
		t.Fatal(first, err)
	}
	terra, err := r.ContractCohorts(ctx, cohortsArgs{Contract: "app", SenderKind: new("terra20")})
	if err != nil || terra.UniqueSenders != 1 || terra.Cohorts[0].Month != "2026-12" {
		t.Fatal(terra, err)
	}
	empty := schema.Exec(ctx, `{transfers(address:"alice' OR 1=1 --"){items{height} next}}`, "", nil)
	if len(empty.Errors) != 0 || string(empty.Data) != `{"transfers":{"items":[],"next":""}}` {
		t.Fatal(string(empty.Data), empty.Errors)
	}
}
