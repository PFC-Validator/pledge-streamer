package signals

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestFeed(t *testing.T) {
	var f Feed
	mux := http.NewServeMux()
	f.Register(mux)
	read := func(path string) *httptest.ResponseRecorder {
		r := httptest.NewRecorder()
		mux.ServeHTTP(r, httptest.NewRequest("GET", "/signals/"+path, nil))
		return r
	}
	if read("latest").Code != 503 || read("0").Code != 400 || read("next?after=9223372036854775807").Code != 400 {
		t.Fatal("initial cursor")
	}
	pub := func(h int64) { f.Publish("unknown", h, "hash", "fill", time.Now(), nil) }
	pub(42)
	done := make(chan *httptest.ResponseRecorder, 4)
	for range 4 {
		go func() { done <- read("next?after=42") }()
	}
	pub(43)
	for range 4 {
		r := <-done
		var v Frame
		if r.Code != 200 || json.Unmarshal(r.Body.Bytes(), &v) != nil || v.Height != 43 || v.Error != "not_configured" || string(v.Items) != "[]" {
			t.Fatal(r)
		}
	}
	pub(45)
	if read("44").Code != 410 || read("46").Code != 404 {
		t.Fatal("gap")
	}
	for i := int64(46); i <= 43+capacity; i++ {
		pub(i)
	}
	pub(42)
	if read("next?after=42").Code != 410 || read(fmt.Sprint(43+capacity)).Code != 200 {
		t.Fatal("ring")
	}
}

func TestNativeChainBinding(t *testing.T) {
	calls := 0
	feed := NewFeed("demo", func(int64, json.RawMessage) ([]byte, error) { calls++; return []byte(`[{"seen":true}]`), nil })
	if !feed.Supports("demo") || feed.Supports("other") {
		t.Fatal("unexpected chain")
	}
	for i, ch := range []string{"other", "demo"} {
		h := int64(i + 1)
		feed.Publish(ch, h, "hash", "local", time.Now(), nil)
		raw, _ := feed.read(h)
		var frame Frame
		if json.Unmarshal(raw, &frame) != nil || (frame.Error == "") != (ch == "demo") {
			t.Fatal(string(raw))
		}
	}
	if calls != 1 {
		t.Fatal(calls)
	}
}
