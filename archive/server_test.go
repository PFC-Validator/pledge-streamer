package archive

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"github.com/jackc/pgx/v5"
)

func TestArchiveAPIWithPostgres(t *testing.T) {
	dsn := os.Getenv("PLEDGE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set PLEDGE_TEST_DATABASE_URL to test with PostgreSQL")
	}
	ctx := t.Context()
	db, err := store.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	schema := "pledge_api_test_" + strings.ToLower(rand.Text())
	quoted := pgx.Identifier{schema}.Sanitize()
	if _, err := db.Pool().Exec(ctx, "CREATE SCHEMA "+quoted); err != nil {
		t.Fatal(err)
	}
	defer db.Pool().Exec(ctx, "DROP SCHEMA "+quoted+" CASCADE")

	testDSN, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	params := testDSN.Query()
	params.Set("search_path", schema)
	testDSN.RawQuery = params.Encode()
	archive, err := store.Open(ctx, testDSN.String())
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	if err := archive.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	blockHash := strings.Repeat("1", 64)
	incarnationID, err := archive.EnsureLane(ctx, store.Lane{
		Slug: "pledge-fixture", ChainID: "fixture", Incarnation: 1, AnchorHeight: 1, AnchorHash: blockHash,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := archive.EnsureLane(ctx, store.Lane{
		Slug: "pledge-fixture", ChainID: "fixture", Incarnation: 2, AnchorHeight: 1, AnchorHash: strings.Repeat("2", 64),
	}); err != nil {
		t.Fatal(err)
	}
	raw := []byte{1, 2, 3}
	hash := sha256.Sum256(raw)
	block := store.Block{
		Height: 1, Time: time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC), Hash: blockHash,
		Header: json.RawMessage(`{"chain_id":"fixture"}`),
		Results: json.RawMessage(`{"txs_results":[{"code":"0","events":[
			{"type":"transfer","attributes":[{"key":"sender","value":"sender"},
				{"key":"recipient","value":"receiver"},{"key":"amount","value":"5uluna"}]}]},
			{"code":0}],"finalize_block_events":[{"type":"reward"}]}`),
		Transactions: []store.Transaction{
			{Raw: raw, Messages: []store.Message{{TypeURL: "/cosmos.bank.v1beta1.MsgSend",
				Sender: "sender", Body: json.RawMessage(`{"@type":"/cosmos.bank.v1beta1.MsgSend"}`)},
				{TypeURL: "/cosmos.gov.v1.MsgVote", Sender: "sender", Body: json.RawMessage(`{"proposal_id":"42","option":1}`)},
				{TypeURL: "/cosmwasm.wasm.v1.MsgExecuteContract", Sender: "sender", ContractAddress: "hub", Body: json.RawMessage(`{"contract":"hub"}`)}}},
			{Raw: []byte{4, 5, 6}},
		},
	}
	if err := archive.WriteBlocks(ctx, incarnationID, []store.Block{block}); err != nil {
		t.Fatal(err)
	}

	reader, err := OpenReader(ctx, testDSN.String())
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	var ro, timeout string
	if err := reader.QueryRow(ctx, "SELECT current_setting('transaction_read_only'),current_setting('statement_timeout')").Scan(&ro, &timeout); err != nil || ro != "on" || timeout != "4s" {
		t.Fatalf("reader settings %q %q: %v", ro, timeout, err)
	}
	api := archiveAPI{db: reader}.routes()
	checks := []struct {
		path string
		want int
		body string
	}{
		{"/v1/pledge-fixture/1/transactions?proposal_id=42&expand=messages&status=success", 200, `"messages":[`},
		{"/v1/pledge-fixture/1/transactions?address=other&role=sender&contract=hub&expand=messages&status=success", 200, `"transactions":[]`},
		{"/v1/pledge-fixture/1/transactions?address=sender&role=sender&contract=hub&expand=messages&status=success", 200, `"height":1`},
		{"/v1/pledge-fixture/1/transfers?address=sender&counterparty=receiver&direction=out", 200, `"amount":"5"`},
		{"/v1/pledge-fixture/1/transfer-totals?address=receiver&direction=in&max_height=1", 200, `"group":"2026-12"`},
		{"/v1/pledge-fixture/1/contract-cohorts?contract=hub", 200, `"unique_senders":1`},
		{"/healthz", 200, `"ok"`},
		{"/readyz", 200, `"ready"`},
		{"/v1/lanes", 200, `"pledge-fixture"`},
		{"/v1/pledge-fixture/1/coverage", 200, `"start_height":1`},
		{"/v1/pledge-fixture/1/transactions?address=receiver", 200, `"roles":["recipient"]`},
		{"/v1/pledge-fixture/1/transactions?limit=1", 200, `"next":"1:1"`},
		{"/v1/pledge-fixture/1/transactions?limit=1&before=1:1", 200, `"tx_index":0`},
		{"/v1/pledge-fixture/1/blocks/1", 200, `"finalize_block_events"`},
		{"/v1/pledge-fixture/1/blocks/1", 200, `"txs":["AQID","BAUG"]`},
		{"/v1/pledge-fixture/1/transactions?height=1&address=receiver&before=1%3A1", 200, `"tx_index":0`},
		{fmt.Sprintf("/v1/pledge-fixture/1/transactions/%s", hex.EncodeToString(hash[:])), 200, `"raw_tx":"AQID"`},
		{fmt.Sprintf("/v1/pledge-fixture/2/transactions/%s", hex.EncodeToString(hash[:])), 404, `"record absent from archive"`},
	}
	for _, test := range checks {
		t.Run(test.path, func(t *testing.T) {
			res := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, test.path, nil)
			api.ServeHTTP(res, req)
			response := res.Result()
			defer response.Body.Close()
			data, err := io.ReadAll(response.Body)
			if err != nil {
				t.Fatal(err)
			}
			if response.StatusCode != test.want || !strings.Contains(string(data), test.body) {
				t.Fatalf("got status %d and %s, want %d and %s", response.StatusCode, data, test.want, test.body)
			}
		})
	}
}
