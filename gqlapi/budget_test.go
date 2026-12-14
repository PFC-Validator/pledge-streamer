package gqlapi

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

func TestQueryBudgetPerOperation(t *testing.T) {
	_, schema, err := New(nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	h := Transport(t.Context(), schema)
	var fields strings.Builder
	for i := 0; i <= maxQueryFields; i++ {
		fmt.Fprintf(&fields, "q%d:tlaLiquidity{digest} ", i)
	}
	req := operationRequest{Query: "{" + fields.String() + "}"}
	post := func(op operationRequest) string {
		body, err := json.Marshal(op)
		if err != nil {
			t.Fatal(err)
		}
		rec := httptest.NewRecorder()
		r := httptest.NewRequest("POST", "/graphql", strings.NewReader(string(body)))
		r.Header.Set("Content-Type", "application/json")
		h.ServeHTTP(rec, r)
		return rec.Body.String()
	}
	if got := post(req); !strings.Contains(got, errBudget.Error()) || strings.Contains(got, "q0") {
		t.Fatal(got)
	}
	if got := post(operationRequest{Query: "{tlaLiquidity{digest}}"}); !strings.Contains(got, `"tlaLiquidity":null`) {
		t.Fatal(got)
	}
	out := make(chan operationEvent, 2)
	(&socketOperation{id: "one"}).execute(t.Context(), schema, req, out)
	if got := <-out; got.frame.Type != "error" || !strings.Contains(fmt.Sprint(got.frame.Payload), errBudget.Error()) {
		t.Fatal(got.frame)
	}
}

func TestNestedSnapshotBudget(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snapshot.json")
	if err := os.WriteFile(path, []byte(tlaSample), 0600); err != nil {
		t.Fatal(err)
	}
	schema, err := HistoricalWithSnapshots(nil, 1, path)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		fields    string
		wantError bool
	}{{"thenNow", false}, {"a:thenNow b:thenNow", true}} {
		ctx, cancel := withBudget(t.Context())
		budget(ctx).output.Store(maxOutputBytes - 400)
		result := checkedResponse(ctx, schema.Exec(ctx, "{tlaLiquidity{"+tc.fields+"}}", "", nil))
		cancel()
		if (len(result.Errors) > 0) != tc.wantError {
			t.Fatal(tc.fields, result.Errors, string(result.Data))
		}
	}
}

type budgetRows struct {
	pgx.Rows
	scanned int
}

func (r *budgetRows) RawValues() [][]byte { return [][]byte{[]byte("hello"), []byte("world")} }
func (r *budgetRows) Scan(...any) error   { r.scanned++; return nil }

func TestQueryRowBudgetBeforeScan(t *testing.T) {
	ctx, cancel := withBudget(t.Context())
	defer cancel()
	budget(ctx).read.Store(maxReadBytes - 10)
	rows := &budgetRows{}
	var scanner pgx.RowScanner = queryRow{ctx: ctx}
	if err := scanner.ScanRow(rows); err != nil {
		t.Fatal(err)
	}
	if err := scanner.ScanRow(rows); err != errBudget || rows.scanned != 1 || ctx.Err() == nil {
		t.Fatal(err, rows.scanned, ctx.Err())
	}
}

func TestPostgresPageBudgetBeforeTransfer(t *testing.T) {
	db, _ := testDB(t)
	ctx, cancel := withBudget(t.Context())
	defer cancel()
	// Leave enough room for one row. Each of the first two fits individually.
	// The last row is tiny, but must stay suppressed once the page overflows.
	budget(ctx).read.Store(maxReadBytes - 1500)
	rows, err := readPage(ctx, db, `
 SELECT i, repeat('x', CASE WHEN i=1 THEN 1 ELSE $1::int END)
 FROM generate_series(1,3) i ORDER BY i DESC LIMIT $2`, 1000, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("missing first row", rows.Err())
	}
	var i int
	var value string
	if err := rows.Scan(&i, &value); err != nil || i != 3 || len(value) != 1000 {
		t.Fatal("unexpected projected row", i, len(value), err)
	}
	for range 2 {
		if !rows.Next() {
			t.Fatal("missing over-budget marker", rows.Err())
		}
		for _, raw := range rows.RawValues() {
			if raw != nil {
				t.Fatalf("over-budget column reached driver (%d bytes)", len(raw))
			}
		}
	}
	if rows.Next() || rows.Err() != nil {
		t.Fatal("unexpected page end", rows.Err())
	}

	// Verify the single-row path with a compressible TOAST value.
	if _, err := db.Exec(ctx, "CREATE TABLE budget_fixture AS SELECT repeat('x', 1048576) AS body"); err != nil {
		t.Fatal(err)
	}
	err = readOne(ctx, db, "SELECT body FROM budget_fixture").Scan(queryRow{ctx, []any{&value}})
	if err != errBudget || ctx.Err() == nil || len(value) != 1000 {
		t.Fatalf("oversized value was scanned or not rejected: %v %v %d", err, ctx.Err(), len(value))
	}
}
