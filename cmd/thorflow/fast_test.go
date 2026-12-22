package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestAwaitHeight(t *testing.T) {
	var f feed
	f.publish(42, []byte("old"))
	done := make(chan string, 1)
	go func() {
		w := httptest.NewRecorder()
		f.ServeHTTP(w, httptest.NewRequest("GET", "/flow?after=42", nil))
		done <- w.Body.String()
	}()
	select {
	case <-done:
		t.Fatal("returned duplicate height")
	case <-time.After(10 * time.Millisecond):
	}
	f.publish(43, []byte("new"))
	if <-done != "new" {
		t.Fatal("missed update")
	}
	w := httptest.NewRecorder()
	f.ServeHTTP(w, httptest.NewRequest("GET", "/flow?after=44", nil))
	if w.Body.String() != "new" {
		t.Fatal("masked regression")
	}
}

func TestScheduledStartBoundToHeight(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"result":{"round_state":{"height/round/step":"43/0/1","start_time":"2026-12-22T23:43:57Z"}}}`)
	}))
	defer server.Close()
	old := *comet
	*comet = server.URL
	defer func() { *comet = old }()
	if nextStart(42) == nil || nextStart(43) != nil {
		t.Fatal("wrong round")
	}
}

func TestCommittedHeadChecks(t *testing.T) {
	now := time.Now()
	h := commit{Chain: "thorchain-1", Height: 29214171, Hash: fmt.Sprintf("%064x", 1), Root: fmt.Sprintf("%064x", 2), Time: now}
	if !h.valid(29214170, now) || h.valid(h.Height, now) || h.valid(0, now.Add(31*time.Second)) {
		t.Fatal("height or age")
	}
	h.Chain = "other"
	if h.valid(0, now) {
		t.Fatal("chain")
	}
	h.Chain = "thorchain-1"
	h.Root = ""
	if h.valid(0, now) {
		t.Fatal("root")
	}
}
