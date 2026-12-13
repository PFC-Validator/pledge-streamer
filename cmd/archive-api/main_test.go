package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/archive"
	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"github.com/jackc/pgx/v5"
)

func TestAdoptInPlace(t *testing.T) {
	dsn := os.Getenv("PLEDGE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires PostgreSQL")
	}
	ctx := t.Context()
	admin, err := store.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	s := "adopt_" + strings.ToLower(rand.Text())
	quoted := pgx.Identifier{s}.Sanitize()
	if _, err = admin.Pool().Exec(ctx, "CREATE SCHEMA "+quoted); err != nil {
		t.Fatal(err)
	}
	defer admin.Pool().Exec(context.Background(), "DROP SCHEMA "+quoted+" CASCADE")
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", s)
	u.RawQuery = q.Encode()
	db, err := store.Open(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	hash := strings.Repeat("b", 64)
	lane := store.Lane{Slug: "demo-1", Incarnation: 1, ChainID: "demo-1", AnchorHeight: 123, AnchorHash: hash}
	id, err := db.EnsureLane(ctx, lane)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := archive.OpenReader(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if _, err := readerAPI(ctx, reader, lane); err == nil {
		t.Fatal("missing cursor accepted")
	}
	block := store.Block{Height: 123, Time: time.Now().UTC(), Hash: hash, Header: json.RawMessage(`{"chain_id":"demo-1"}`), Results: json.RawMessage(`{"txs_results":[{"code":0,"events":[{"type":"transfer","attributes":[{"key":"sender","value":"source"},{"key":"recipient","value":"target"},{"key":"amount","value":"123utest"}]}]}]}`), Transactions: []store.Transaction{{Raw: []byte("abc"), Memo: "memo"}}}
	if err := db.WriteLive(ctx, id, block); err != nil {
		t.Fatal(err)
	}
	if _, err := readerAPI(ctx, db.Pool(), lane); err == nil {
		t.Fatal("unexpected write pool")
	}
	private, err := readerAPI(ctx, reader, lane)
	if err != nil {
		t.Fatal(err)
	}
	rest := archive.Handler(reader)
	for _, tc := range []struct{ path, want string }{{"/v1/demo-1/1/blocks/123", `"txs":["YWJj"]`}, {"/v1/demo-1/1/transactions?address=source&limit=10", `"memo":"memo"`}, {"/v1/demo-1/1/transfer-totals?address=source&direction=out", `"amount":"123"`}} {
		w := httptest.NewRecorder()
		rest.ServeHTTP(w, httptest.NewRequest("GET", tc.path, nil))
		if w.Code != 200 || !strings.Contains(w.Body.String(), tc.want) {
			t.Fatal(tc, w.Code, w.Body.String())
		}
	}
	body := `{"query":"{__schema {subscriptionType{name}} archive {lastHeight} accountActivity(address:\"source\"){items{hash memo rawTx}} transfers(address:\"target\"){items{amount}}}"}`
	req := httptest.NewRequest("POST", "/graphql", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	private.ServeHTTP(w, req)
	for _, key := range []string{`"subscriptionType":null`, `"lastHeight":123`, `"rawTx":"YWJj"`, `"amount":"123"`} {
		if !strings.Contains(w.Body.String(), key) {
			t.Fatal(w.Code, w.Body.String(), key)
		}
	}
	w = httptest.NewRecorder()
	rest.ServeHTTP(w, req)
	if w.Code < 400 {
		t.Fatal("GraphQL exposed on explorer listener")
	}
	w = httptest.NewRecorder()
	private.ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
	if w.Code != 200 || strings.Contains(w.Body.String(), "Live subscriptions") || !strings.Contains(w.Body.String(), "Monthly totals") {
		t.Fatal("directory mismatch")
	}
	for _, path := range []string{"/coverage", "/entries", "/subscribe", "/metrics", "/readyz"} {
		if !strings.Contains(w.Body.String(), path) {
			t.Errorf("missing %s in directory", path)
		}
	}
	for _, path := range []string{"/net_info", "/mempool/subscribe", "/signals/latest"} {
		if strings.Contains(w.Body.String(), path) {
			t.Errorf("reader-only %s in directory", path)
		}
	}
	get := func(path string, status int, want string) {
		t.Helper()
		rec := httptest.NewRecorder()
		private.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		if rec.Code != status || !strings.Contains(rec.Body.String(), want) {
			t.Errorf("GET %s: %d %s", path, rec.Code, rec.Body.String())
		}
	}
	get("/healthz", 200, `"status":"ok"`)
	get("/readyz", 200, `"status":"ready"`)
	get("/metrics", 200, `archive_api_live_next_height{lane="demo-1",incarnation="1"} 124`)
	get("/coverage", 200, `"archive_tip":123`)
	get("/entries?topic=transfers&from_height=123", 200, `"amount":"123"`)
	get("/subscribe?topic=invalid", 400, "invalid")
	get("/v1/demo-1/1/blocks/123", 200, `"txs":["YWJj"]`)
	for _, path := range []string{"/entries?topic=transfers", "/coverage", "/metrics", "/subscribe?topic=invalid"} {
		rec := httptest.NewRecorder()
		rest.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		if rec.Code < 400 {
			t.Fatal("private route on explorer", path)
		}
	}
	if n, err := db.LiveNext(ctx, id, 1); err != nil || n != 124 {
		t.Fatal(n, err)
	}
	testSummaryPages(t, db.Pool(), id, private, rest)
	wrong := lane
	wrong.AnchorHash = strings.Repeat("a", 64)
	if _, err := readerAPI(ctx, reader, wrong); err == nil {
		t.Fatal("wrong anchor accepted")
	}
	// Model loss of the pin in this disposable schema. The old deployment
	// should leave the ready pool without failing its process probe.
	if _, err := db.Pool().Exec(ctx, "UPDATE lane_details SET slug='tenant-a'; UPDATE incarnations SET chain_id='fixture-2'"); err != nil {
		t.Fatal(err)
	}
	get("/readyz", 503, `"status":"unavailable"`)
	get("/healthz", 200, `"status":"ok"`)
	get("/metrics", 200, `archive_api_ready{lane="demo-1",incarnation="1"} 0`)
	lane.ChainID, lane.Slug = "fixture-2", "tenant-b"
	if _, err := readerAPI(ctx, reader, lane); err == nil {
		t.Fatal("wrong lane accepted")
	}
	lane.Slug = "tenant-a"
	private, err = readerAPI(ctx, reader, lane)
	if err != nil {
		t.Fatal(err)
	}
	get("/coverage", 200, `"lane":"tenant-a"`)
	get("/metrics", 200, `archive_api_ready{lane="tenant-a",incarnation="1"} 1`)
	get("/v1/tenant-a/1/blocks/123", 200, `"txs":["YWJj"]`)
}
