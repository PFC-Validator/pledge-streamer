//go:build !wasip1

package main

import (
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

	"github.com/PFC-Validator/pledge-streamer/signals"
)

// Exercise the same guest and long-poll client without a node or an open port.
func TestPhoenixFeed(t *testing.T) {
	dir := t.TempDir()
	wasm := filepath.Join(dir, "burst.wasm")
	cmd := exec.Command("go", "build", "-trimpath", "-ldflags=-s -w", "-buildmode=c-shared", "-o", wasm, ".")
	cmd.Env = append(os.Environ(), "GOOS=wasip1", "GOARCH=wasm", "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	data, err := os.ReadFile(wasm)
	if err != nil {
		t.Fatal(err)
	}
	manifest := filepath.Join(dir, "burst.json")
	config := fmt.Sprintf(`{"schema":1,"lane":"phoenix-1","chain_id":"phoenix-1","incarnation":1,"primary":"burst","modules":[{"name":"burst","version":1,"stream":"block","path":%q,"sha256":"%x"}]}`, wasm, sha256.Sum256(data))
	if err := os.WriteFile(manifest, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	var feed signals.Feed
	id := signals.Identity{Lane: "phoenix-1", Chain: "phoenix-1", Incarnation: 1}
	if err := feed.Configure(t.Context(), manifest, id, nil); err != nil {
		t.Fatal(err)
	}
	defer feed.Close()
	mux := http.NewServeMux()
	feed.Register(mux)
	client := &http.Client{Transport: localFeed{mux}}
	for i, failed := range []int{4, 6} {
		height := int64(42 + i)
		txs := make([]txResult, 10)
		for j := range failed {
			txs[j].Code = 7
		}
		raw, err := json.Marshal(map[string][]txResult{"txs_results": txs})
		if err != nil {
			t.Fatal(err)
		}
		feed.Publish(id.Chain, height, strings.Repeat("AA", 32), "local", time.Now(), raw)
		frame, err := read(client, height-1)
		if err != nil || frame.Height != height {
			t.Fatalf("height %d: %v, %v", height, frame, err)
		}
		if i == 0 {
			latest, err := read(client, 0)
			if err != nil || latest.Height != height {
				t.Fatalf("latest: %v, %v", latest, err)
			}
		}
		want := []string{"[]", `[{"kind":"failure_burst","failed":6,"total":10}]`}[i]
		if string(frame.Items) != want {
			t.Fatalf("got %s, want %s", frame.Items, want)
		}
		t.Logf("Phoenix #%d · %d/10 failed · %s", height, failed, frame.Items)
	}
}

type localFeed struct{ http.Handler }

func (f localFeed) RoundTrip(r *http.Request) (*http.Response, error) {
	w := httptest.NewRecorder()
	f.ServeHTTP(w, r)
	return w.Result(), nil
}
