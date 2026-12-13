package signals

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/inputs"
)

func guest(t *testing.T) module {
	t.Helper()
	path := filepath.Join(t.TempDir(), "signal.wasm")
	c := exec.Command("go", "build", "-trimpath", "-ldflags=-s -w", "-buildmode=c-shared", "-o", path, "../extensions/testdata/signal")
	c.Env = append(os.Environ(), "GOOS=wasip1", "GOARCH=wasm", "CGO_ENABLED=0")
	if b, e := c.CombinedOutput(); e != nil {
		t.Fatalf("%s %s", e, b)
	}
	b, e := os.ReadFile(path)
	if e != nil {
		t.Fatal(e)
	}
	return module{Name: "one", Version: 1, Path: path, SHA: fmt.Sprintf("%x", sha256.Sum256(b))}
}
func config(t *testing.T, m manifest) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "manifest.json")
	b, e := json.Marshal(m)
	if e != nil {
		t.Fatal(e)
	}
	if err := os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}
func TestWasmGenerators(t *testing.T) {
	id := Identity{"branch", "same-chain", 1}
	m := guest(t)
	price := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"as_of":%q,"height":42,"data":{"price":"2.400"}}`, time.Now().UTC().Format(time.RFC3339Nano))
	}))
	defer price.Close()
	m.Inputs.Feeds = []inputs.Feed{{Name: "price", URL: price.URL, PollSeconds: 30, MaxAgeSeconds: 60}}
	m.Local = []LocalQuery{{Name: "pool", Contract: "pair", Msg: json.RawMessage(`{"pool":{}}`)}}
	other := m
	other.Name = "two"
	other.Local = nil
	other.Inputs = inputs.Config{}
	cfg := manifest{id, 1, "one", []module{m, other}}
	var f Feed
	hash := strings.Repeat("AA", 32)
	read := func(ctx context.Context, h int64, b string, q LocalQuery) (json.RawMessage, error) {
		if q.Contract != "pair" || h != 42 || b != hash {
			return nil, fmt.Errorf("wrong block")
		}
		return json.RawMessage(`{"reserve":"1700"}`), nil
	}
	if err := f.Configure(t.Context(), config(t, cfg), id, read); err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	mux := http.NewServeMux()
	f.Register(mux)
	fetch := func(path string, h int64) Frame {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
			var v Frame
			if w.Code == 200 && json.Unmarshal(w.Body.Bytes(), &v) == nil && v.Height == h {
				return v
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("frame timeout", path, h)
		return Frame{}
	}
	for end := time.Now().Add(3 * time.Second); ; {
		if _, e := f.plugins.primary.provider.Snapshot(42, time.Now()); e == nil {
			break
		}
		if time.Now().After(end) {
			t.Fatal("feed not ready")
		}
		time.Sleep(time.Millisecond)
	}
	block := json.RawMessage(`{"txs_results":[{"code":5},{"code":0}]}`)
	f.Publish(id.Chain, 42, hash, "local", time.Now(), block)
	a, b := fetch("/signals/latest", 42), fetch("/generators/two/signals/42", 42)
	if a.Generator != "one" || a.CodeSHA != m.SHA || len(a.InputSHA) != 64 || a.Error != "" || b.Error != "" || a.InputSHA == b.InputSHA ||
		!strings.Contains(string(a.Items), `"local_reads":1,"sources":1,"tx_index":1`) || !strings.Contains(string(b.Items), `"local_reads":0,"sources":0`) {
		t.Fatalf("outputs %+v %s %+v %s", a, a.Items, b, b.Items)
	}
	f.Publish(id.Chain, 43, hash, "stream", time.Now(), block)
	if got := fetch("/signals/43", 43); got.Error != "local_state_unavailable" {
		t.Fatalf("%+v", got)
	}
	f.Publish(id.Chain, 44, hash, "fill", time.Now(), block)
	if got := fetch("/signals/44", 44); got.Error != "historical_input" {
		t.Fatal(got)
	}
	f.Publish(id.Chain, 45, hash, "local", time.Now().Add(2*time.Minute), block)
	if got := fetch("/signals/45", 45); got.Error != "sources_unavailable" {
		t.Fatal(got)
	}
}
func TestGeneratorPins(t *testing.T) {
	id := Identity{"pledge-1", "shared-test-chain", 1}
	m := module{Name: "test", Version: 1, Path: "/no/guest.wasm", SHA: strings.Repeat("a", 64)}
	bad := m
	bad.Path = "relative"
	for _, cfg := range []manifest{{Identity{"pledge-2", id.Chain, 1}, 1, "test", []module{m}}, {id, 1, "test", []module{bad}}, {id, 2, "test", []module{m}}} {
		f := new(Feed)
		if err := f.Configure(t.Context(), config(t, cfg), id, nil); err == nil || !strings.Contains(err.Error(), "invalid") {
			t.Errorf("accepted invalid manifest %v", err)
		}
	}
}
func TestAdmissionAndTransactionStreams(t *testing.T) {
	id := Identity{"demo", "demo-1", 1}
	m := guest(t)
	m.Stream = "mempool"
	tx := m
	tx.Name = "ordered"
	tx.Stream = "transactions"
	cfg := manifest{id, 1, "ordered", []module{m, tx}}
	var f Feed
	path := config(t, cfg)
	if err := f.Configure(t.Context(), path, id, nil); err == nil {
		t.Fatal("accepted admissions on RPC")
	}
	if err := f.ConfigureHost(t.Context(), path, id, nil, true); err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	mux := http.NewServeMux()
	f.Register(mux)
	at := time.Now()
	hash := strings.Repeat("AB", 32)
	f.PublishBlock(id.Chain, 11, hash, "local", at, json.RawMessage(`{"txs_results":[{"code":0}]}`), nil, [][]byte{{1, 2}})
	f.PublishArrival(11, 1, at, hash, []byte{1}, 0)
	f.PublishArrival(11, 2, at, hash, []byte{2}, 0)
	for _, path := range []string{"/generators/one/signals/1", "/generators/one/signals/2", "/signals/11"} {
		end := time.Now().Add(5 * time.Second)
		for {
			out := httptest.NewRecorder()
			mux.ServeHTTP(out, httptest.NewRequest("GET", path, nil))
			if out.Code == 200 {
				var v Frame
				if err := json.Unmarshal(out.Body.Bytes(), &v); err != nil || v.Height != 11 || v.Error != "" {
					t.Fatalf("%s: %s", path, out.Body)
				}
				if v.Tentative != (v.Stream == "mempool") || v.Tentative != (v.Sequence > 0) || v.Tentative != strings.HasPrefix(path, "/generators/") {
					t.Fatalf("bad identity %+v", v)
				}
				break
			}
			if time.Now().After(end) {
				t.Fatal(path, out.Code)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}
