package archive

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func block(h int64) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"block_id":{"hash":"%064X"},"block":{"header":{"chain_id":"demo","height":"%d","time":"2025-02-01T00:00:00Z","last_block_id":{"hash":"%064X"}},"data":{"txs":["AQ=="]},"last_commit":null}}`, h, h, h-1))
}

func results(h int64) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"height":"%d","txs_results":[{"code":5,"gas_wanted":"56","gas_used":"53","events":[]}]}`, h))
}

func TestRejectMismatchedInput(t *testing.T) {
	a := &Archive{lane: Lane{ChainID: "demo"}}
	for _, pair := range [][2]json.RawMessage{
		{block(2), results(1)},
		{block(1), results(2)},
		{block(1), json.RawMessage(`{"height":"1","txs_results":[]}`)},
		{json.RawMessage(strings.Replace(string(block(1)), "demo", "different", 1)), results(1)},
	} {
		if err := a.Write(t.Context(), 1, pair[0], pair[1], true); err == nil {
			t.Fatal("expected mismatched input to be rejected")
		}
	}
}

func TestArchiveIntegration(t *testing.T) {
	dsn := os.Getenv("PLEDGE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set PLEDGE_TEST_DATABASE_URL to a PostgreSQL URL")
	}
	ctx := t.Context()
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)
	schema := "archive_test_" + strings.ToLower(rand.Text())
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := admin.Exec(cleanup, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	}()
	uri, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	q := uri.Query()
	q.Set("search_path", schema)
	uri.RawQuery = q.Encode()
	a, err := Open(ctx, uri.String(), Lane{Slug: "demo", ChainID: "demo", Incarnation: 1, AnchorHeight: 2, AnchorHash: fmt.Sprintf("%064X", 2)})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	linked, err := Attach(ctx, uri.String(), "demo", "demo", 1)
	if err != nil {
		t.Fatal(err)
	}
	if linked.ID() != a.ID() || linked.Lane().AnchorHeight != 2 || !strings.EqualFold(linked.Lane().AnchorHash, a.Lane().AnchorHash) {
		t.Fatal("incorrect attachment")
	}
	linked.Close()
	if _, err = Attach(ctx, uri.String(), "demo", "demo", 2); !errors.Is(err, ErrConflict) {
		t.Fatalf("unexpected incarnation: %v", err)
	}

	cursor := func(expected int64) {
		t.Helper()
		if got, err := a.LiveNext(ctx, 3); err != nil || got != expected {
			t.Fatalf("live next %d, want %d, err %v", got, expected, err)
		}
	}
	cursor(3)
	if err := a.Write(ctx, 4, block(4), results(4), true); !errors.Is(err, ErrConflict) {
		t.Fatalf("accepted live hole: %v", err)
	}
	if err := a.Write(ctx, 3, block(3), results(3), false); err != nil {
		t.Fatal(err)
	}
	changed := json.RawMessage(strings.Replace(string(results(3)), `"53"`, `"54"`, 1))
	if err := a.Write(ctx, 3, block(3), changed, true); !errors.Is(err, ErrConflict) {
		t.Fatalf("changed gas: %v", err)
	}
	altered := json.RawMessage(strings.Replace(string(block(3)), "AQ==", "Ag==", 1))
	if err := a.Write(ctx, 3, altered, results(3), true); !errors.Is(err, ErrConflict) {
		t.Fatalf("changed transaction: %v", err)
	}
	cursor(3)
	for _, h := range []int64{3, 3, 4, 3} {
		if err := a.Write(ctx, h, block(h), results(h), true); err != nil {
			t.Fatal(err)
		}
	}
	cursor(5)
	if gaps, err := a.Fill(ctx, 2, 5, nil, true); err != nil || !slices.Equal(gaps, []Range{{Start: 5, End: 5}, {Start: 2, End: 2}}) {
		t.Fatalf("dry run %v: %v", gaps, err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h, _ := strconv.ParseInt(r.URL.Query().Get("height"), 10, 64)
		switch r.URL.Path {
		case "/block":
			fmt.Fprintf(w, `{"result":%s}`, block(h))
		case "/block_results":
			if h == 2 {
				http.Error(w, "pruned", http.StatusNotFound)
				return
			}
			fmt.Fprintf(w, `{"result":%s}`, results(h))
		default:
			t.Errorf("unexpected endpoint %s", r.URL)
		}
	}))
	defer server.Close()
	gaps, err := a.Fill(ctx, 2, 5, []EndpointConfig{{URL: server.URL, RequestsPerSecond: 100}}, false)
	if err == nil || !slices.Equal(gaps, []Range{{Start: 2, End: 2}}) {
		t.Fatalf("partial fill %v: %v", gaps, err)
	}
	if gaps, err := a.Fill(ctx, 3, 5, nil, false); err != nil || len(gaps) > 0 {
		t.Fatalf("covered retry %v: %v", gaps, err)
	}
	cursor(5)
	empty := json.RawMessage(strings.Replace(string(block(2)), `["AQ=="]`, "null", 1))
	for range 2 {
		if err := a.Write(ctx, 2, empty, json.RawMessage(`{"height":"2","txs_results":null}`), false); err != nil {
			t.Fatalf("empty block replay: %v", err)
		}
	}
	var count int
	if err := a.Pool().QueryRow(ctx, `SELECT COUNT(*) FROM transactions WHERE incarnation_id=$1 AND result_code=5 AND gas_used=53`, a.ID()).Scan(&count); err != nil || count != 3 {
		t.Fatalf("failed transaction count %d: %v", count, err)
	}
	// A split writer must confirm the exact state batch, including its root.
	hash, root := make([]byte, 32), make([]byte, 32)
	hash[31], root[31] = 6, 9
	withRoot := json.RawMessage(strings.Replace(string(results(6)), "\"height\"", fmt.Sprintf("\"app_hash\":\"%X\",\"height\"", root), 1))
	if err := a.Write(ctx, 6, block(6), withRoot, false); err != nil {
		t.Fatal(err)
	}
	if err := a.CaptureState(ctx, 6, hash, root, "v1-test", []StateRecord{}); err != nil {
		t.Fatal(err)
	}
	for _, data := range []string{"[]", "[{}]"} {
		ok, err := a.HasCapture(ctx, 6, hash, root, "v1-test", json.RawMessage(data))
		if err != nil || ok != (data == "[]") {
			t.Fatal("capture confirmation", data, ok, err)
		}
	}
	root[0]++
	if ok, err := a.HasCapture(ctx, 6, hash, root, "v1-test", json.RawMessage("[]")); err != nil || ok {
		t.Fatal("wrong application root acknowledged", err)
	}
}
