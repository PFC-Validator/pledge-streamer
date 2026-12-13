package reader

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/archive"
	"github.com/PFC-Validator/pledge-streamer/archivefeed"
)

func config() Config {
	return Config{Lane: archive.Lane{Slug: "demo", ChainID: "demo-1", Incarnation: 1, AnchorHeight: 1, AnchorHash: fmt.Sprintf("%064x", 1)}}
}
func pair(h, parent int64) ([]byte, []byte) {
	raw := fmt.Sprintf(`{"block_id":{"hash":"%064x"},"block":{"header":{"height":"%d","chain_id":"demo-1","last_block_id":{"hash":"%064x"},"time":"2026-01-01T00:00:00Z"},"data":{"txs":["AQI="]}}}`, h, h, parent)
	return []byte(raw), []byte(fmt.Sprintf(`{"height":"%d","txs_results":[{"code":0}]}`, h))
}
func TestPinAndWindow(t *testing.T) {
	node, err := New(t.Context(), config())
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	mux := node.Handler()
	get := func(path string, code int) []byte {
		t.Helper()
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != code {
			t.Fatalf("%s: got %d", path, w.Code)
		}
		return w.Body.Bytes()
	}
	get("/v1/head", 503)
	get("/generators", 200)
	raw, res := pair(2, 1)
	if node.Commit(2, raw, res, true) == nil {
		t.Fatal("skipped checkpoint")
	}
	for h := int64(1); h <= 129; h++ {
		block, result := pair(h, h-1)
		if err = node.Commit(h, block, result, false); err != nil {
			t.Fatal(err)
		}
		block[0] = 'x'
	}
	get("/v1/block/1", 410)
	get("/v1/block/130", 404)
	get("/v1/block/0", 400)
	var pairData archivefeed.Pair
	if err = json.Unmarshal(get("/v1/block/2", 200), &pairData); err != nil || string(pairData.Block) != string(raw) {
		t.Fatal("incorrect retained pair")
	}
	get("/", 200)
	get("/metrics", 200)
	get("/status.json", 200)
	raw, res = pair(130, 33)
	if node.Commit(130, raw, res, true) == nil || node.Head().Tip != 129 {
		t.Fatal("accepted fork")
	}
}
func TestFollowRPC(t *testing.T) {
	hash := fmt.Sprintf("%064x", 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		var data []byte
		block, res := pair(1, 0)
		switch q.URL.Path {
		case "/block":
			data = block
		case "/block_results":
			data = res
		case "/status":
			data = []byte(`{"node_info":{"network":"demo-1"},"sync_info":{"latest_block_height":"1"}}`)
		default:
			http.NotFound(w, q)
			return
		}
		fmt.Fprintf(w, `{"jsonrpc":"2.0","id":1,"result":%s}`, data)
	}))
	defer upstream.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	r, e := New(ctx, config())
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	stopped := make(chan error, 1)
	go func() { stopped <- r.Follow(ctx, upstream.URL) }()
	for r.Head().Tip != 1 {
		select {
		case e := <-stopped:
			t.Fatalf("follow failed %v", e)
		case <-ctx.Done():
			t.Fatal("no committed block")
		case <-time.After(10 * time.Millisecond):
		}
	}
	cancel()
	<-stopped
	if !strings.EqualFold(r.hash, hash) {
		t.Fatal("wrong ID")
	}
}
