package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/PFC-Validator/pledge-streamer/rollup"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestSummaryQuery(t *testing.T) {
	const base = "name=bank-totals&version=1"
	if q, ok := parseSummary(base); !ok || q.limit != 32 {
		t.Fatal(q)
	}
	for _, s := range []string{"", "name=bank", "version=2", "name=BAD&version=1", "name=bank&version=01", "name=bank&version=2147483648",
		base + "&name=other", base + "&limit=0", base + "&limit=65", base + "&limit=1&limit=2", base + "&after=bad",
		base + "&after=" + strings.Repeat("A", 513), base + "&profile=store", base + "&from_height=1"} {
		if _, ok := parseSummary(s); ok {
			t.Errorf("accepted %q", s)
		}
	}
}

func testSummaryPages(t *testing.T, pool *pgxpool.Pool, id int64, private, rest http.Handler) {
	t.Helper()
	ctx := t.Context()
	const base = "/summaries?name=bank&version=1"
	request := func(path string, status int, want string) summaryPage {
		t.Helper()
		rec := httptest.NewRecorder()
		private.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		if rec.Code != status || rec.Header().Get("Cache-Control") != "no-store" || !strings.Contains(rec.Body.String(), want) || strings.Contains(rec.Body.String(), "module-state-marker") {
			t.Fatalf("%s: %d %s", path, rec.Code, rec.Body.String())
		}
		var p summaryPage
		if status == 200 {
			if err := json.Unmarshal(rec.Body.Bytes(), &p); err != nil {
				t.Fatal(err)
			}
		}
		return p
	}
	exec := func(s string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, s, args...); err != nil {
			t.Fatal(err)
		}
	}
	request("/summaries", 400, "invalid_parameters")
	request(base, 404, "summary_not_configured")
	exec(rollup.Schema)
	request(base, 404, "summary_not_configured")
	exec(`INSERT INTO archive_aggregators
  (incarnation_id,name,version,code_sha256,start_height,receipt_from,next_height,state)
  VALUES($1,'bank',1,repeat('b',64),1,1,3,'{"scratch":"module-state-marker"}'),
        ($1,'bank',2,repeat('c',64),1,1,1,'null')`, id)
	empty := request(base, 200, `"receipts":[]`)
	if empty.More || empty.Next != 3 || empty.ReceiptFrom != 1 || empty.After != "" {
		t.Fatal(empty)
	}
	exec(`INSERT INTO archive_receipts
  (incarnation_id,name,version,from_height,through_height,block_hash,code_sha256,input_sha256,receipt_id,summary,block_month)
  VALUES ($1,'bank',1,4,8,repeat('f',64),repeat('b',64),repeat('c',64),repeat('2',64),'{"count":100}',CURRENT_DATE),
         ($1,'bank',1,1,3,repeat('a',64),repeat('b',64),repeat('e',64),repeat('1',64),'{"count":99}',CURRENT_DATE)`, id)
	exec(`UPDATE archive_aggregators SET receipt_from=9,next_height=11 WHERE version=1`)
	first := request(base+"&limit=1", 200, `"count":99`)
	if len(first.Receipts) != 1 || !first.More || first.Receipts[0].Through != 3 || first.After == "" || first.Lane != "demo-1" {
		t.Fatal(first)
	}
	if again := request(base+"&limit=1", 200, "receipt_id"); again.After != first.After || again.Receipts[0].ID != first.Receipts[0].ID {
		t.Fatal("unstable ID")
	}
	next := base + "&after=" + first.After
	second := request(next, 200, `"count":100`)
	if len(second.Receipts) != 1 || second.More || second.Receipts[0].From != 4 || second.Receipts[0].Through != 8 || second.After == first.After {
		t.Fatal(second)
	}
	if tail := request(base+"&after="+second.After, 200, `"receipts":[]`); tail.After != second.After || tail.More {
		t.Fatal(tail)
	}
	request("/summaries?name=bank&version=2&after="+first.After, 409, "cursor_mismatch")
	parsed, _ := parseSummary("name=bank&version=1&after=" + first.After)
	parsed.after.ID = strings.Repeat("f", 64)
	request(base+"&after="+parsed.after.encode(), 409, "cursor_mismatch")
	exec("UPDATE archive_receipts SET from_height=5 WHERE through_height=8")
	request(next, 503, "summary_unavailable")
	exec("UPDATE archive_receipts SET from_height=4 WHERE through_height=8")
	exec("DELETE FROM archive_receipts WHERE through_height=3")
	request(base, 503, "summary_unavailable")
	exec("UPDATE archive_aggregators SET expired_through=3 WHERE version=1")
	request(next, 410, "cursor_expired")
	if retained := request(base, 200, "receipt_id"); retained.Expired != 3 || retained.After != second.After {
		t.Fatal(retained)
	}
	rec := httptest.NewRecorder()
	rest.ServeHTTP(rec, httptest.NewRequest("GET", base, nil))
	if rec.Code < 400 {
		t.Fatal("summaries leaked through explorer")
	}
	exec("ALTER TABLE archive_receipts RENAME TO missing_receipts")
	request(base, 503, "summary_unavailable")
}
