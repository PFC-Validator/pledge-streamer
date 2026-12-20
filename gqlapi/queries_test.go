package gqlapi

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const eventFixture = `{
 "txs_results":[
  {"code":"0","events":[
   {"type":"transfer","attributes":[]},
   {"type":"wasm","attributes":[{"key":"_contract_address","value":"demo1alpha"},{"key":"amount","value":"3"},{"key":"amount","value":"8"}]},
   {"type":"wasm-event","attributes":[{"key":"_contract_address","value":"demo1beta"}]}
  ]},
  {"code":5,"events":[{"type":"wasm","attributes":[{"key":"_contract_address","value":"demo1failed"}]}]}
 ],
 "finalize_block_events":[{"type":"wasm","attributes":[{"key":"_contract_address","value":"demo1gamma"}]}]
}`

func TestArchivedEvents(t *testing.T) {
	events, err := archivedEvents(123, nil, []byte(eventFixture), []string{"A", "B"})
	if err != nil || len(events) != 3 {
		t.Fatalf("events=%v err=%v", events, err)
	}
	first := events[0]
	if first.Height != 123 || first.TxHash != "A" || first.TxIndex != 0 || first.EventIndex != 1 || first.Contract != "demo1alpha" || len(first.Attributes) != 3 || first.Attributes[2].Value != "8" {
		t.Fatal(first)
	}
	if events[1].Type != "wasm-event" || events[1].EventIndex != 2 || events[2].TxIndex != -1 || events[2].TxHash != "" {
		t.Fatal(events)
	}
	addr := "demo1beta"
	matches, err := archivedEvents(123, &addr, []byte(eventFixture), []string{"A", "B"})
	if err != nil || len(matches) != 1 || matches[0].Contract != addr {
		t.Fatal(matches, err)
	}
	if _, err := archivedEvents(123, nil, []byte(eventFixture), []string{"A"}); err == nil {
		t.Fatal("accepted mismatched results")
	}
}

func TestQueryBounds(t *testing.T) {
	var r QueryResolver
	ctx := t.Context()
	for _, limit := range []int32{-1, 0, 101} {
		if _, err := r.Blocks(ctx, struct{ Limit, Before *int32 }{Limit: &limit}); err == nil {
			t.Error("accepted limit", limit)
		}
		if _, err := r.Transactions(ctx, TransactionArgs{Limit: &limit}); err == nil {
			t.Error("accepted limit", limit)
		}
	}
	if _, err := r.Transaction(ctx, struct{ Hash string }{strings.Repeat("g", 64)}); err == nil {
		t.Error("accepted nonhex hash")
	}
	if _, err := r.Block(ctx, struct{ Height *int32 }{new(int32)}); err == nil {
		t.Error("accepted zero height")
	}
	if _, err := r.ContractEvents(ctx, struct {
		Height   int32
		Contract *string
	}{1, new(string)}); err == nil {
		t.Error("accepted empty contract")
	}
}

func testDB(t *testing.T) (*pgxpool.Pool, int64) {
	db, id, _ := fixtureDB(t)
	return db.Pool(), id
}
func fixtureDB(t *testing.T) (*store.Store, int64, store.Lane) {
	return fixtureLane(t, "fixture", "fixture")
}
func fixtureDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("PLEDGE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set PLEDGE_TEST_DATABASE_URL for PostgreSQL integration")
	}
	ctx := t.Context()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	schema := "graphql_" + strings.ToLower(rand.Text())
	quoted := pgx.Identifier{schema}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+quoted); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = admin.Exec(context.Background(), "DROP SCHEMA "+quoted+" CASCADE") })
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	params := u.Query()
	params.Set("search_path", schema)
	u.RawQuery = params.Encode()
	return u.String()
}

func fixtureLane(t *testing.T, slug, chain string) (*store.Store, int64, store.Lane) {
	t.Helper()
	ctx := t.Context()
	db, err := store.Open(ctx, fixtureDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	anchor := strings.Repeat("a", 64)
	lane := store.Lane{Slug: slug, Incarnation: 1, ChainID: chain, AnchorHeight: 1, AnchorHash: anchor}
	id, err := db.EnsureLane(ctx, lane)
	if err != nil {
		t.Fatal(err)
	}
	return db, id, lane
}
func TestPostgresGraphQLArchive(t *testing.T) {
	ctx := t.Context()
	db, id, lane := fixtureDB(t)
	anchor := lane.AnchorHash
	lane.Incarnation++
	other, err := db.EnsureLane(ctx, lane)
	if err != nil {
		t.Fatal(err)
	}
	raw := []byte("test tx")
	sum := sha256.Sum256(raw)
	hash := hex.EncodeToString(sum[:])
	ts := time.Date(2026, 12, 12, 5, 0, 0, 0, time.UTC)
	header := json.RawMessage(`{"chain_id":"fixture"}`)
	blocks := []store.Block{
		{Height: 1, Hash: anchor, Header: header, Time: ts, Results: json.RawMessage(`{"txs_results":null}`)},
		{Height: 2, ParentHash: anchor, Hash: strings.Repeat("b", 64), Header: header, Time: ts.Add(time.Second),
			ProposerAddress: strings.Repeat("c", 40), Results: json.RawMessage(eventFixture),
			Transactions: []store.Transaction{{Raw: raw, GasWanted: 5000000000, GasUsed: 4000000000}, {Raw: []byte("other tx"), Code: 5}}},
	}
	if err := db.WriteBlocks(ctx, id, blocks); err != nil {
		t.Fatal(err)
	}
	schema, err := Historical(db.Pool(), id)
	if err != nil {
		t.Fatal(err)
	}
	const query = "{blocks(limit:2){height txs header blockResults}}"
	full := schema.Exec(ctx, query, "", nil)
	if len(full.Errors) != 0 || !strings.Contains(string(full.Data), `"height":2`) {
		t.Fatal(full.Errors, string(full.Data))
	}
	limited, cancel := withBudget(ctx)
	defer cancel()
	budget(limited).read.Store(maxReadBytes - 32)
	resp := checkedResponse(limited, schema.Exec(limited, query, "", nil))
	if len(resp.Errors) != 1 || resp.Errors[0].Message != errBudget.Error() || len(resp.Data) != 0 {
		t.Fatal(resp.Errors, string(resp.Data))
	}
	ctx, cancel = withBudget(ctx)
	defer cancel()
	r := &QueryResolver{&Root{db: db.Pool(), id: id}}
	b, err := r.Block(ctx, struct{ Height *int32 }{})
	if err != nil || b == nil || b.Height != 2 || b.TxCount != 2 || b.Proposer != strings.Repeat("C", 40) {
		t.Fatal(b, err)
	}
	one := int32(1)
	page, err := r.Blocks(ctx, struct{ Limit, Before *int32 }{&one, &b.Height})
	if err != nil || len(page) != 1 || page[0].Height != 1 || page[0].TxCount != 0 {
		t.Fatal(page, err)
	}
	tx, err := r.Transaction(ctx, struct{ Hash string }{hash})
	if err != nil || tx == nil || tx.Hash != strings.ToUpper(hash) || tx.GasWanted != "5000000000" || tx.GasUsed != "4000000000" {
		t.Fatal(tx, err)
	}
	txs, err := r.Transactions(ctx, TransactionArgs{Height: &b.Height})
	if err != nil || len(txs) != 2 || txs[0].Code != "5" || txs[1].Index != 0 {
		t.Fatal(txs, err)
	}
	events, err := r.ContractEvents(ctx, struct {
		Height   int32
		Contract *string
	}{Height: 2})
	if err != nil || len(events) != 3 || events[0].TxHash != tx.Hash {
		t.Fatal(events, err)
	}
	r.id = other
	if foreign, err := r.Transaction(ctx, struct{ Hash string }{hash}); err != nil || foreign != nil {
		t.Fatal("cross-incarnation leak", foreign, err)
	}
}
