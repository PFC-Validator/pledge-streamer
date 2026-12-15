package replica

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestParameters(t *testing.T) {
	handler := Handler(nil, 1)
	for _, path := range []string{"/entries?topic=unknown", "/entries?topic=state&profile=" + strings.Repeat("a", 257), "/coverage?topic=contracts", "/entries?topic=state", "/entries?topic=market", "/subscribe?topic=transfers&limit=65", "/entries?topic=contracts&after=x", "/entries?topic=transfers&profile=bank", "/subscribe?topic=contracts&from_height=1&from_height=1"} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 400 {
			t.Errorf("%s got %d", path, w.Code)
		}
	}
}

func TestReplica(t *testing.T) {
	dsn := os.Getenv("PLEDGE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set PLEDGE_TEST_DATABASE_URL to run against PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	admin, err := pgxpool.New(ctx, dsn)
	check(err)
	defer admin.Close()
	schema := fmt.Sprintf("pledge_replica_%d", time.Now().UnixNano())
	_, err = admin.Exec(ctx, "CREATE SCHEMA "+schema)
	check(err)
	defer func() { _, err := admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); check(err) }()
	u, err := url.Parse(dsn)
	check(err)
	params := u.Query()
	params.Set("search_path", schema)
	u.RawQuery = params.Encode()
	s, err := store.Open(ctx, u.String())
	check(err)
	defer s.Close()
	check(s.Migrate(ctx))
	hash := func(h int64) string { return fmt.Sprintf("%064x", h) }
	id, err := s.EnsureLane(ctx, store.Lane{Slug: "demo", ChainID: "demo-1", Incarnation: 1, AnchorHeight: 10, AnchorHash: hash(10)})
	check(err)
	write := func(h int64) {
		b := store.Block{Height: h, Time: time.Date(2025, time.February, 1, 0, 0, int(h)-12, 0, time.UTC), Hash: hash(h), ParentHash: hash(h - 1), Header: json.RawMessage(`{"chain_id":"demo-1"}`), Results: json.RawMessage(`{}`)}
		if h == 10 {
			b.Results = json.RawMessage(`{"txs_results":[{"code":0,"events":[{"type":"transfer","attributes":[{"key":"sender","value":"a"},{"key":"recipient","value":"b"},{"key":"amount","value":"9223372036854775809uluna"}]}]}]}`)
			b.Transactions = []store.Transaction{{Raw: []byte("tx"), Messages: []store.Message{{TypeURL: "/cosmwasm.wasm.v1.MsgExecuteContract", ContractAddress: "wasm1", Sender: "a"}}}}
		}
		check(s.WriteBlocks(ctx, id, []store.Block{b}))
	}
	write(10)
	server := httptest.NewServer(Handler(s.Pool(), id))
	defer server.Close()
	client := &http.Client{Timeout: 10 * time.Second}
	get := func(path string, status int) page {
		t.Helper()
		r, err := client.Get(server.URL + path)
		check(err)
		defer r.Body.Close()
		var p page
		check(json.NewDecoder(r.Body).Decode(&p))
		if r.StatusCode != status {
			t.Fatalf("%s got %d %+v", path, r.StatusCode, p)
		}
		return p
	}
	p := get("/entries?topic=transfers&limit=1", 200)
	if len(p.Entries) != 1 || !strings.Contains(string(p.Entries[0].Items), `"9223372036854775809"`) || p.After == "" {
		t.Fatalf("transfer %+v", p)
	}
	// A busy height resumes at the next key without repeating the boundary row.
	_, err = s.Pool().Exec(ctx, `INSERT INTO transfers(incarnation_id,block_month,height,tx_index,transfer_index,event_index,sender,recipient,denom,amount)
 SELECT incarnation_id,block_month,height,tx_index,n,event_index,sender,recipient,denom,amount
 FROM transfers CROSS JOIN generate_series(1,4096) n WHERE height=10 AND transfer_index=0`)
	check(err)
	firstPart := get("/entries?topic=transfers", 200)
	if len(firstPart.Entries) != 1 || firstPart.Entries[0].Next.Index != chunkRows || firstPart.Lag != 1 {
		t.Fatal("missing continuation")
	}
	rest := get("/entries?topic=transfers&after="+firstPart.After, 200)
	if len(rest.Entries) != 1 || rest.Entries[0].Height != 10 || rest.Lag != 0 || !strings.Contains(string(rest.Entries[0].Items), `"transfer_index":4096`) {
		t.Fatal("incorrect continuation")
	}
	if done := get("/entries?topic=transfers&after="+rest.After, 200); len(done.Entries) > 0 {
		t.Fatal("repeated height")
	}
	_, err = s.Pool().Exec(ctx, "DELETE FROM transfers WHERE height=10 AND transfer_index>0")
	check(err)
	get("/entries?topic=contracts&after="+p.After, 409)
	contract := get("/entries?topic=contracts", 200)
	if !strings.Contains(string(contract.Entries[0].Items), "wasm1") {
		t.Fatal("missing contract")
	}
	stream, err := client.Get(server.URL + "/subscribe?topic=transfers")
	check(err)
	defer stream.Body.Close()
	decoder := json.NewDecoder(stream.Body)
	var first, second page
	check(decoder.Decode(&first))
	if first.After != p.After {
		t.Fatal("replay mismatch")
	}
	write(11)
	for len(second.Entries) == 0 {
		check(decoder.Decode(&second))
	}
	stream.Body.Close()
	if second.Entries[0].Height != 11 || string(second.Entries[0].Items) != "[]" {
		t.Fatal("missing live empty height")
	}
	write(13)
	coverage := get("/coverage?limit=1", 200)
	if !coverage.More || len(coverage.Ranges) != 1 || coverage.Ranges[0] != (interval{10, 11}) {
		t.Fatalf("coverage %+v", coverage)
	}
	gap := get("/entries?topic=transfers&after="+second.After, 409)
	if gap.Gap == nil || gap.Gap.Start != 12 || gap.After != second.After {
		t.Fatalf("gap %+v", gap)
	}
	write(12)
	filled := get("/entries?topic=transfers&after="+second.After, 200)
	if len(filled.Entries) != 2 || filled.Entries[0].Height != 12 || filled.Lag != 0 {
		t.Fatal("missing fill")
	}
	_, err = s.Pool().Exec(ctx, `CREATE TABLE IF NOT EXISTS readnode_changes(incarnation_id bigint,height bigint,block_hash bytea,profile text,changes jsonb,primary key(incarnation_id,height,profile))`)
	check(err)
	_, err = s.Pool().Exec(ctx, `INSERT INTO readnode_changes VALUES($1,10,decode($2,'hex'),'bank','[{"store":"bank","key":"AQ==","value":"Ag==","delete":false}]')`, id, hash(10))
	check(err)
	state := get("/entries?topic=state&profile=bank", 200)
	if len(state.Entries) != 1 || state.Gap == nil || state.Gap.Start != 11 {
		t.Fatalf("state %+v", state)
	}
	get("/entries?topic=state&profile=other&after="+state.After, 409)
	_, err = s.Pool().Exec(ctx, `UPDATE readnode_changes SET changes='[]'`)
	check(err)
	get("/entries?topic=state&profile=bank&after="+state.After, 409)
	check(s.Maintain(ctx, time.Date(2025, time.March, 1, 0, 0, 0, 0, time.UTC), 1))
	expired := get("/entries?topic=transfers&after="+p.After, 409)
	if expired.Earliest != 12 || expired.Gap == nil || expired.Gap.Start != 11 {
		t.Fatalf("retention %+v", expired)
	}
	resumed := get("/entries?topic=transfers&after="+second.After, 200)
	if resumed.After != filled.After {
		t.Fatal("resume changed after retention")
	}
	_, err = s.Pool().Exec(ctx, `UPDATE incarnations SET incarnation=2`)
	check(err)
	get("/entries?topic=transfers&after="+p.After, 409)
}
