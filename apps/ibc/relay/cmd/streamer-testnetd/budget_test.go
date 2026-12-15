package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestAliasesShareCooldown(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Retry-After", "400")
		w.WriteHeader(403)
	}))
	defer srv.Close()
	b := &budget{transport: http.DefaultTransport}
	hc := &http.Client{Transport: b, Timeout: time.Second}
	r, e := hc.Get(srv.URL)
	if e != nil {
		t.Fatal(e)
	}
	r.Body.Close()
	if _, e = hc.Get(srv.URL + "/other"); e == nil || calls != 1 || time.Until(b.blocked) < 399*time.Second {
		t.Fatal("did not honor denial")
	}
}
