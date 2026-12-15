package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/gqlapi"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"golang.org/x/time/rate"
)

const sampleAddress = "terra1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqq486l9a"
const sampleResult = `{"data":{"archive":{"slug":"phoenix-1","chainId":"phoenix-1","incarnation":1,"coverage":[{"startHeight":124,"endHeight":125}],"nextAfter":124},"transfers":{"items":[{"amount":"123456789123456789123456789"}],"next":"125:2:1"}}}`

func proxy(t *testing.T, h http.HandlerFunc) *archive {
	t.Helper()
	upstream := httptest.NewServer(h)
	t.Cleanup(upstream.Close)
	a, err := newArchive(upstream.URL+"/graphql", 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	return a
}
func connect(t *testing.T, a *archive) *mcp.ClientSession {
	t.Helper()
	srv := httptest.NewServer(a.handler())
	t.Cleanup(srv.Close)
	c := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil)
	session, err := c.Connect(t.Context(), &mcp.StreamableClientTransport{Endpoint: srv.URL + "/mcp"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { session.Close() })
	return session
}

func TestTools(t *testing.T) {
	schema, err := gqlapi.Historical(nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	type operation struct {
		Query     string
		Variables map[string]any
	}
	requests := make(chan operation, 1)
	a := proxy(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.RequestURI() != "/graphql" || r.Header.Get("Content-Type") != "application/json" {
			t.Error("unexpected upstream request")
		}
		var op operation
		if err := json.NewDecoder(r.Body).Decode(&op); err != nil {
			t.Error(err)
		}
		if errs := schema.ValidateWithVariables(op.Query, op.Variables); len(errs) != 0 {
			t.Errorf("invalid GraphQL operation %v", errs)
		}
		requests <- op
		fmt.Fprint(w, sampleResult)
	})
	a.budget = rate.NewLimiter(rate.Inf, 1)
	session := connect(t, a)
	tools, err := session.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	tests := map[string]struct {
		field string
		args  map[string]any
	}{
		"get_coverage":         {"archive(after:", map[string]any{"after": 124}},
		"get_block":            {"block(", map[string]any{"height": 125}},
		"get_transaction":      {"transaction(", map[string]any{"hash": strings.Repeat("a", 64)}},
		"get_account_history":  {"accountActivity(", map[string]any{"address": sampleAddress, "success": false, "limit": 3, "cursor": "125:2"}},
		"get_transfers":        {"transfers(", map[string]any{"address": sampleAddress, "cursor": "125:2:1", "direction": "in", "denom": "uluna"}},
		"get_transfer_totals":  {"transferTotals(", map[string]any{"address": sampleAddress, "direction": "out", "minHeight": 124, "maxHeight": 125, "cursor": "YWJj", "groupBy": "counterparty"}},
		"get_contract_events":  {"contractEvents(", map[string]any{"contract": sampleAddress, "height": 125}},
		"get_governance_votes": {"votes(", map[string]any{"proposalId": "123", "voter": sampleAddress, "limit": 1, "cursor": "125:2:1"}},
	}
	if len(tools.Tools) != len(tests) {
		t.Fatalf("unexpected catalog size %d", len(tools.Tools))
	}
	for _, tool := range tools.Tools {
		t.Run(tool.Name, func(t *testing.T) {
			test, ok := tests[tool.Name]
			if !ok || tool.Annotations == nil || !tool.Annotations.ReadOnlyHint {
				t.Fatal("unexpected tool")
			}
			res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: tool.Name, Arguments: test.args})
			if err != nil {
				t.Fatal(err)
			}
			if res.IsError || res.StructuredContent == nil || len(res.Content) != 1 {
				t.Fatalf("bad response %+v", res.Content)
			}
			if !strings.Contains(res.Content[0].(*mcp.TextContent).Text, "123456789123456789123456789") {
				t.Fatal("lost precision")
			}
			op := <-requests
			want, _ := json.Marshal(test.args)
			got, _ := json.Marshal(op.Variables)
			if string(want) != string(got) || !strings.Contains(op.Query, test.field) || !strings.Contains(op.Query, "coverage{") {
				t.Fatalf("unexpected operation %+v", op)
			}
			if tool.Name == "get_transfer_totals" && !strings.Contains(op.Query, "after:$cursor") {
				t.Error("wrong continuation direction")
			}
		})
	}
}

func TestInvalidInputsStayLocal(t *testing.T) {
	a := proxy(t, func(http.ResponseWriter, *http.Request) { t.Error("unexpected GraphQL request") })
	session := connect(t, a)
	for _, test := range []struct {
		name string
		args map[string]any
	}{
		{"get_coverage", map[string]any{"after": -1}},
		{"get_block", map[string]any{"height": 0}},
		{"get_block", map[string]any{"height": 123, "query": "unused"}},
		{"get_transaction", map[string]any{"hash": "missing"}},
		{"get_account_history", map[string]any{"address": "bad"}},
		{"get_account_history", map[string]any{"address": sampleAddress, "limit": 51}},
		{"get_transfers", map[string]any{"address": sampleAddress, "direction": "unknown"}},
		{"get_transfer_totals", map[string]any{"address": sampleAddress, "direction": "out", "minHeight": 1, "maxHeight": 500001}},
		{"get_governance_votes", map[string]any{"proposalId": "-1"}},
	} {
		res, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: test.name, Arguments: test.args})
		if err == nil && !res.IsError {
			t.Errorf("accepted %s %v", test.name, test.args)
		}
	}
}

func TestFailureHandling(t *testing.T) {
	for _, body := range []string{
		strings.Replace(sampleResult, "phoenix-1", "pledge-1", 1),
		strings.Replace(sampleResult, `"data"`, `"errors":[{"message":"private"}],"data"`, 1),
		"private", strings.Repeat("x", maxResponse+1),
	} {
		a := proxy(t, func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, body) })
		if data, err := a.query(t.Context(), "", coverage{}); err == nil || strings.Contains(err.Error(), "private") || data != nil {
			t.Error("accepted or exposed upstream error")
		}
	}
	var calls atomic.Int32
	a := proxy(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Redirect(w, r, "/other", http.StatusTemporaryRedirect)
	})
	for _, want := range []error{errUnavailable, errUnavailable, errBusy} {
		if _, err := a.query(t.Context(), "", coverage{}); !errors.Is(err, want) {
			t.Errorf("got %v, want %v", err, want)
		}
	}
	if calls.Load() != 2 {
		t.Error("redirect followed or budget exceeded")
	}
}

func TestUpstreamBudget(t *testing.T) {
	const endpoint = "http://localhost/graphql"
	for _, tc := range [][2]int{{0, 20}, {-1, 20}, {10, 0}, {10, -1}} {
		if _, err := newArchive(endpoint, tc[0], tc[1]); err == nil {
			t.Errorf("accepted invalid budget %v", tc)
		}
	}
	a, err := newArchive(endpoint, 10, 20)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if !a.budget.AllowN(now, 20) || a.budget.AllowN(now, 1) {
		t.Fatal("expected an initial burst of exactly 20 reads")
	}
	later := now.Add(time.Second)
	if !a.budget.AllowN(later, 10) || a.budget.AllowN(later, 1) {
		t.Fatal("expected exactly 10 new reads after one second")
	}
}

func TestHTTP(t *testing.T) {
	a := proxy(t, func(http.ResponseWriter, *http.Request) { t.Error("unexpected GraphQL request") })
	h := a.handler()
	for _, tc := range []struct {
		method, path, origin, body string
		status                     int
	}{
		{"GET", "/healthz", "", "", 200}, {"GET", "/mcp", "", "", 405}, {"POST", "/", "", "", 404},
		{"POST", "/mcp", "https://example.org", "", 403}, {"POST", "/mcp", origin, strings.Repeat("x", maxRequest+1), 413},
	} {
		r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		if tc.origin != "" {
			r.Header.Set("Origin", tc.origin)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Errorf("got %d, want %d", w.Code, tc.status)
		}
	}
}
