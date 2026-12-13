package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/gqlapi"
	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"golang.org/x/time/rate"
)

func TestPostgresTools(t *testing.T) {
	ctx := t.Context()
	dsn := os.Getenv("PLEDGE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set PLEDGE_TEST_DATABASE_URL for PostgreSQL integration")
	}
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	name := "mcp_" + strings.ToLower(rand.Text())
	quoted := pgx.Identifier{name}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+quoted); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = admin.Exec(context.Background(), "DROP SCHEMA "+quoted+" CASCADE") })
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", name)
	u.RawQuery = q.Encode()
	db, err := store.Open(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	lane := store.Lane{Slug: "phoenix-1", ChainID: "phoenix-1", Incarnation: 1, AnchorHeight: 1, AnchorHash: strings.Repeat("a", 64)}
	id, err := db.EnsureLane(ctx, lane)
	if err != nil {
		t.Fatal(err)
	}
	raw := []byte("test tx")
	b := store.Block{Height: 1, Hash: lane.AnchorHash, Time: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC),
		Header: json.RawMessage(`{"chain_id":"phoenix-1"}`), Results: json.RawMessage(`{"txs_results":[{"code":0}]}`),
		Transactions: []store.Transaction{{Raw: raw, GasUsed: 4000000000}}}
	if err := db.WriteBlocks(ctx, id, []store.Block{b}); err != nil {
		t.Fatal(err)
	}
	schema, err := gqlapi.Historical(db.Pool(), id)
	if err != nil {
		t.Fatal(err)
	}
	a := proxy(t, gqlapi.Transport(ctx, schema).ServeHTTP)
	a.budget = rate.NewLimiter(rate.Inf, 1)
	client := connect(t, a)
	for _, tc := range []struct {
		name string
		args map[string]any
		want string
	}{
		{"get_coverage", map[string]any{}, `"startHeight":1`},
		{"get_block", map[string]any{"height": 1}, `"txCount":1`},
		{"get_transaction", map[string]any{"hash": fmt.Sprintf("%x", sha256.Sum256(raw))}, `"gasUsed":"4000000000"`},
		{"get_account_history", map[string]any{"address": sampleAddress}, `"accountActivity":{`},
		{"get_transfers", map[string]any{"address": sampleAddress}, `"transfers":{`},
		{"get_transfer_totals", map[string]any{"address": sampleAddress, "direction": "in", "minHeight": 1, "maxHeight": 1}, `"transferTotals":{`},
		{"get_contract_events", map[string]any{"height": 1, "contract": sampleAddress}, `"contractEvents":[]`},
		{"get_governance_votes", map[string]any{"proposalId": "1"}, `"votes":{`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, err := client.CallTool(t.Context(), &mcp.CallToolParams{Name: tc.name, Arguments: tc.args})
			if err != nil {
				t.Fatal(err)
			}
			got, err := json.Marshal(res.StructuredContent)
			if err != nil || res.IsError || !strings.Contains(string(got), tc.want) {
				t.Fatalf("unexpected result %s %v", got, err)
			}
		})
	}
}
