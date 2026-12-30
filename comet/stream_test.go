package comet

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"

	"github.com/gorilla/websocket"
	"strings"
	"testing"
	"time"
)

func TestDecodeEvent(t *testing.T) {
	frame := func(root string) []byte {
		return fmt.Appendf(nil, `{"block_id":{"hash":"%s"},"block":{"header":{"height":"42","chain_id":"demo","time":"2026-01-01T00:00:00Z"}},"result_finalize_block":{"events":[{"type":"transfer"}],"app_hash":%s}}`, strings.Repeat("AB", 32), root)
	}
	b, err := DecodeEvent("demo", frame(`"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="`))
	if err != nil || b.Height != 42 || !bytes.Contains(b.Results, []byte(`"txs_results":[]`)) || !bytes.Contains(b.Results, []byte(`"finalize_block_events":[`)) {
		t.Fatal(b, err)
	}
	for _, root := range []string{`""`, "null", "false", `"AA=="`, `"invalid!"`} {
		if _, err := DecodeEvent("demo", frame(root)); err == nil {
			t.Fatalf("accepted %s", root)
		}
	}
}

func TestStreamGapAndRetry(t *testing.T) {
	now := time.Now()
	last := Cursor{Height: 3, Hash: "a", Time: now}
	b := Block{Height: 5, ParentHash: "b", Hash: "c", Time: now}
	repair := Block{Height: 4, ParentHash: "a", Hash: "b", Time: now}
	fetch := func(_ context.Context, h int64) (Block, error) {
		if h != 4 {
			t.Fatal(h)
		}
		return repair, nil
	}
	calls := ""
	emit := func(_ context.Context, _ Block, _ time.Time, source string) error {
		calls += source
		if calls == "fillstream" {
			return errors.New("sink unavailable")
		}
		return nil
	}
	step := func() (bool, error) { return last.accept(t.Context(), b, now, fetch, emit) }
	if _, err := step(); err == nil || last.Height != 3 || calls != "" {
		t.Fatal("advanced without root")
	}
	repair.Results = []byte(`{"app_hash":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}`)
	if _, err := step(); err == nil || last.Height != 4 {
		t.Fatal(last, err)
	}
	if ok, err := step(); err != nil || !ok || last.Height != 5 {
		t.Fatal(last, err)
	}
	if ok, err := step(); err != nil || ok || calls != "fillstreamstream" {
		t.Fatal("duplicate advanced progress")
	}
	b.Hash = "fork"
	if _, err := step(); err == nil {
		t.Fatal("accepted conflicting block")
	}
}

func TestLiveStream(t *testing.T) {
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		if _, _, err := ws.ReadMessage(); err != nil {
			return
		}
		_ = ws.WriteJSON(map[string]any{"result": map[string]any{}})
		_ = ws.WriteMessage(websocket.TextMessage, fmt.Appendf(nil, `{"result":{"query":%q,"data":{"value":{"block_id":{"hash":"%s"},"block":{"header":{"height":"42","chain_id":%q,"time":"2025-02-01T00:00:00Z"}},"result_finalize_block":{"app_hash":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}}}}}`, newBlockQuery, strings.Repeat("AB", 32), testChain))
	}))
	defer srv.Close()
	client := testClient(t, EndpointConfig{URL: srv.URL, RequestsPerSecond: 1000})
	client.httpClient.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) { return sampleBlock(testChain, "10", testAnchor), nil })
	done := errors.New("complete")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err := client.Stream(ctx, Cursor{}, func(_ context.Context, b Block, at time.Time, source string) error {
		if b.Height != 42 || at.IsZero() || source != "stream" {
			t.Fatal(b, source)
		}
		return done
	})
	if !errors.Is(err, done) {
		t.Fatal(err)
	}
}
