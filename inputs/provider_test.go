package inputs

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func TestPolling(t *testing.T) {
	now := time.Now().UTC()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"as_of":%q,"height":10,"data":{"price":"2.01"}}`, now.Format(time.RFC3339Nano))
	}))
	defer server.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	p, err := New(ctx, Config{Feeds: []Feed{{"quote", server.URL, 1, 5}}})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, err := p.Snapshot(10, now); err == nil {
		t.Fatal("accepted missing input")
	}
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()
	until := time.Now().Add(3 * time.Second)
	for {
		raw, err := p.Snapshot(10, now)
		if err == nil {
			if !json.Valid(raw) || !strings.Contains(string(raw), `"price":"2.01"`) {
				t.Fatal(string(raw))
			}
			break
		}
		if time.Now().After(until) {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-done; err != context.Canceled {
		t.Fatal(err)
	}
	server.Close()
	for _, check := range []struct {
		height int64
		when   time.Time
	}{{9, now}, {10, now.Add(6 * time.Second)}, {10, now.Add(-time.Second)}} {
		if _, err := p.Snapshot(check.height, check.when); err == nil {
			t.Fatal("accepted stale or future input")
		}
	}
}

func TestBadConfig(t *testing.T) {
	t.Setenv("READNODE_QUERY_URL", "")
	f := Feed{"ok", "https://example.com", 1, 5}
	for _, cfg := range []Config{
		{Feeds: []Feed{f, f}},
		{Feeds: []Feed{{"bad", "http://example.com", 1, 1}}},
		{Feeds: []Feed{{"bad", "https://example.com", 0, 1}}},
		{Views: []View{{"bad", "public", "x; select 1", 1, 1}}},
		{Views: []View{{"bad", "public", "quotes", 1, 1}}},
	} {
		if _, err := New(t.Context(), cfg); err == nil {
			t.Fatal("accepted invalid configuration")
		}
	}
}

func TestInvalidFeed(t *testing.T) {
	for _, raw := range []string{`{"data":123}`, `{"as_of":"2026-01-01T00:00:00Z","data":null}`, strings.Repeat(" ", maxBytes) + `{"as_of":"2026-01-01T00:00:00Z","data":1}`} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, raw) }))
		_, err := readFeed(t.Context(), server.URL)
		server.Close()
		if err == nil {
			t.Fatal("invalid feed accepted")
		}
	}
}

func TestReadOnlyView(t *testing.T) {
	dsn := os.Getenv("PLEDGE_INPUTS_TEST_URL")
	if dsn == "" {
		t.Skip("set PLEDGE_INPUTS_TEST_URL using the README fixture")
	}
	t.Setenv("READNODE_QUERY_URL", dsn)
	view := View{"test", "public", "quotes", 1, 10}
	p, err := New(t.Context(), Config{Views: []View{view}})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	v, err := p.readView(t.Context(), view)
	if err != nil {
		t.Fatal(err)
	}
	if v.Height != 8 || !strings.Contains(string(v.Data), "2.50") {
		t.Fatalf("unexpected data: %+v", v)
	}
}

func TestMixedObservationTimes(t *testing.T) {
	now := time.Now()
	p := Provider{sources: []source{{name: "v", age: time.Minute}}, cache: map[string]observation{"v": {AsOf: now.Add(-time.Second), latest: now.Add(time.Second)}}}
	if _, err := p.Snapshot(5, now); err == nil {
		t.Fatal("admitted a row after trigger")
	}
	if _, err := p.Snapshot(5, now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Snapshot(5, now.Add(time.Minute)); err == nil {
		t.Fatal("oldest row expired")
	}
}
