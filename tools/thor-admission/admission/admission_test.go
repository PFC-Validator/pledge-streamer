package admission

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestNoBlockingOrRetention(t *testing.T) {
	var s Stream
	s.Accept(time.Now(), [32]byte{}, 5)
	ch := make(chan sample, 1)
	s.subscriber.Store(&ch)
	hash := [32]byte{0xab}
	s.Accept(time.Now(), hash, 6)
	hash[0] = 0
	for range 10000 {
		s.Accept(time.Now(), hash, 7)
	}
	if s.dropped.Load() != 10001 {
		t.Fatal(s.dropped.Load())
	}
	got := <-ch
	if got.height != 6 || got.hash[0] != 0xab || got.seq != 2 {
		t.Fatal(got)
	}
}

func TestStreamAndDisconnect(t *testing.T) {
	s := Stream{source: "comet-post-addtx", session: "fixture"}
	srv := httptest.NewServer(&s)
	defer srv.Close()
	r, err := http.Get(srv.URL + "/admissions")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	dec := json.NewDecoder(r.Body)
	var first event
	if err := dec.Decode(&first); err != nil || !first.Heartbeat || first.Session != "fixture" {
		t.Fatal(first, err)
	}
	now := time.Now()
	s.Accept(now, [32]byte{0xab}, 42)
	var tx event
	if err := dec.Decode(&tx); err != nil || tx.Heartbeat || tx.Height != 42 || !tx.At.Equal(now) || tx.Hash != "AB"+strings.Repeat("0", 62) || tx.Sequence != 1 || !tx.Tentative {
		t.Fatal(tx, err)
	}
	r2, err := http.Get(srv.URL + "/admissions")
	if err != nil {
		t.Fatal(err)
	}
	defer r2.Body.Close()
	if r2.StatusCode != 409 {
		t.Fatal("expected second subscriber rejection")
	}
}

func BenchmarkAccept(b *testing.B) {
	var s Stream
	ch := make(chan sample, 1)
	s.subscriber.Store(&ch)
	b.ReportAllocs()
	for range b.N {
		s.Accept(time.Now(), [32]byte{}, 42)
		<-ch
	}
}
