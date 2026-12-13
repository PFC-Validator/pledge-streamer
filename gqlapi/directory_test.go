package gqlapi

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDirectory(t *testing.T) {
	get := func(h http.Handler) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
		if w.Code != 200 || !strings.HasPrefix(w.Header().Get("Content-Type"), "text/html") || !strings.Contains(w.Header().Get("Content-Security-Policy"), "default-src 'none'") {
			t.Fatal(w.Code, w.Header())
		}
		return w
	}
	h := Directory("demo-1", 1, true, false, true)
	page := get(h).Body.String()
	for _, s := range []string{"Pledge", "/v1/lanes", "/v1/demo-1/1/transactions", "/v1/demo-1/1/blocks/{height}", "/coverage", "/entries?topic=transfers", "/subscribe?topic=contracts", "/signals/latest", "/generators", "/generators/{name}/signals/latest", "/graphql", "graphql-transport-ws", "subscription Blocks", "subscription Transactions", "subscription Contracts", "subscription Pending", "type:'complete'"} {
		if !strings.Contains(page, s) {
			t.Errorf("missing %s", s)
		}
	}
	if strings.Contains(page, "/summaries") || strings.Contains(page, "/mempool/subscribe") || strings.Contains(page, "#ZgotmplZ") {
		t.Error("inactive route or invalid link")
	}
	page = get(HistoricalDirectory("demo", 2)).Body.String()
	if !strings.Contains(page, "/summaries?name={name}&amp;version={version}") || !strings.Contains(page, "receipt_id") || strings.Contains(page, "subscription Blocks") || strings.Contains(page, "/generators") {
		t.Fatal("wrong standalone archive routes")
	}
	for _, primary := range []bool{true, false} {
		page = get(StreamDirectory("demo", 2, primary)).Body.String()
		for _, path := range []string{"/generators", "/generators/{name}/signals/latest", "/v1/head", "/v1/block/{height}", "/health", "/status.json", "/metrics"} {
			if !strings.Contains(page, path) {
				t.Errorf("missing streamer route %s", path)
			}
		}
		for _, path := range []string{"/graphql", "/v1/lanes", "/summaries", "/mempool/subscribe", "/entries", "/net_info", "<script>"} {
			if strings.Contains(page, path) {
				t.Errorf("unexpected streamer route %s", path)
			}
		}
		if strings.Contains(page, `href="/signals/latest"`) != primary {
			t.Error("primary generator alias mismatch")
		}
	}
	page = get(Directory("demo", 2, false, true, false)).Body.String()
	if !strings.Contains(page, "/mempool/subscribe") || !strings.Contains(page, "/v1/demo/2/coverage") {
		t.Error("missing active route")
	}
	for _, s := range []string{"/graphql", "/generators", "/signals/", "<script>"} {
		if strings.Contains(page, s) {
			t.Errorf("inactive feature %s", s)
		}
	}
	page = get(Directory("<script>alert(1)</script>", 1, false, false, false)).Body.String()
	if strings.Contains(page, "<script>") {
		t.Error("unescaped slug")
	}
	for _, r := range []*http.Request{httptest.NewRequest(http.MethodGet, "/unknown", nil), httptest.NewRequest(http.MethodPost, "/", nil)} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusNotFound {
			t.Fatal("unexpected path or method")
		}
	}
}
