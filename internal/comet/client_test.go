package comet

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

const (
	testChain      = "pledgeway-rehearsal-1"
	testAnchor     = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	testBlockHash  = "BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"
	otherBlockHash = "CCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCC"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func testClient(t *testing.T, endpoints ...EndpointConfig) *Client {
	t.Helper()
	client, err := New(Config{ChainID: testChain, AnchorHeight: 10, AnchorHash: testAnchor, Endpoints: endpoints, RequestTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func response(result string) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK, Header: make(http.Header),
		Body: io.NopCloser(strings.NewReader(`{"result":` + result + `}`)),
	}
}

func sampleBlock(chain string, height string, hash string) *http.Response {
	return response(fmt.Sprintf(`{"block_id":{"hash":"%s"},"block":{"header":{"height":"%s","chain_id":"%s","time":"2026-12-08T16:21:50.372138704Z","last_block_id":{"hash":"%s"}},"data":{"txs":["AQI="]},"last_commit":{"height":"9"}}}`, hash, height, chain, testAnchor))
}

func TestBlockRetriesPrunedResultsAndRejectsOtherLane(t *testing.T) {
	client := testClient(t,
		EndpointConfig{URL: "http://same-chain-wrong-fork.test", RequestsPerSecond: 1000},
		EndpointConfig{URL: "http://pruned.test", RequestsPerSecond: 1000},
		EndpointConfig{URL: "http://archive.test", RequestsPerSecond: 1000},
	)
	var calls []string
	client.httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		height := req.URL.Query().Get("height")
		calls = append(calls, req.URL.Host+req.URL.Path+"/"+height)
		if height == "10" {
			hash := testAnchor
			if req.URL.Host == "same-chain-wrong-fork.test" {
				hash = otherBlockHash
			}
			return sampleBlock(testChain, height, hash), nil
		}
		if req.URL.Path == "/block" {
			return sampleBlock(testChain, height, testBlockHash), nil
		}
		if req.URL.Host == "pruned.test" {
			return &http.Response{StatusCode: http.StatusInternalServerError, Body: io.NopCloser(strings.NewReader(
				`{"error":{"code":-32603,"message":"Internal error","data":"height 20 is not available, lowest height is 21"}}`,
			))}, nil
		}
		return response(fmt.Sprintf(`{"height":"%s","txs_results":[{"code":7,"gas_wanted":"50","gas_used":42,"events":[]}],"finalize_block_events":[{"type":"mint"}]}`, height)), nil
	})
	block, err := client.Block(context.Background(), 20)
	if err == nil {
		if !strings.HasPrefix(string(block.Raw), `{"block_id":`) {
			t.Fatal("lost raw block response")
		}
		decoded, decodeErr := DecodeBlock(testChain, block.Height, block.Raw, block.Results)
		if decodeErr != nil || decoded.Hash != block.Hash || string(decoded.Raw) != string(block.Raw) {
			t.Fatal("raw block replay mismatch", decodeErr)
		}
	}

	if err != nil {
		t.Fatal(err)
	}
	if block.Height != 20 || block.Hash != testBlockHash || block.ParentHash != testAnchor ||
		!strings.Contains(string(block.Results), "finalize_block_events") || !strings.Contains(string(block.LastCommit), "height") {
		t.Fatalf("unexpected block: %+v", block)
	}
	if len(block.Transactions) != 1 {
		t.Fatalf("unexpected tx count: %d", len(block.Transactions))
	}
	tx := block.Transactions[0]
	sum := sha256.Sum256([]byte{1, 2})
	if tx.Hash != strings.ToUpper(hex.EncodeToString(sum[:])) || tx.Code != 7 || tx.GasWanted != 50 || tx.GasUsed != 42 {
		t.Fatalf("unexpected tx: %+v", tx)
	}
	want := []string{"same-chain-wrong-fork.test/block/10", "pruned.test/block/10", "pruned.test/block/20",
		"pruned.test/block_results/20", "archive.test/block/10", "archive.test/block/20", "archive.test/block_results/20"}
	if strings.Join(calls, ",") != strings.Join(want, ",") {
		t.Fatalf("calls: %v, expected %v", calls, want)
	}
	calls = nil
	if _, err := client.Block(context.Background(), 19); err != nil {
		t.Fatal(err)
	}
	if strings.Join(calls, ",") != "archive.test/block/19,archive.test/block_results/19" {
		t.Fatalf("verified/pruned endpoint state not reused: %v", calls)
	}
}

func TestArchiveEndpointOverrideAndHeightRange(t *testing.T) {
	client := testClient(t, EndpointConfig{
		URL: "http://range.test/path", RequestsPerSecond: 1000,
		MinHeight: 20, MaxHeight: 30, AnchorHeight: 25, AnchorHash: strings.ToLower(testBlockHash),
	})
	var calls []string
	client.httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		height := req.URL.Query().Get("height")
		calls = append(calls, req.URL.Path+"/"+height)
		if req.URL.Path == "/path/block" {
			return sampleBlock(testChain, height, testBlockHash), nil
		}
		return response(fmt.Sprintf(`{"height":%s,"txs_results":[{}]}`, height)), nil
	})
	if _, err := client.Block(context.Background(), 19); err == nil || !strings.Contains(err.Error(), "no configured RPC endpoint") {
		t.Fatalf("expected a useful error for unavailable range, got %v", err)
	}
	if _, err := client.Block(context.Background(), 20); err != nil {
		t.Fatal(err)
	}
	if strings.Join(calls, ",") != "/path/block/25,/path/block/20,/path/block_results/20" {
		t.Fatalf("unexpected calls: %v", calls)
	}
}

func TestMalformedResultsNeverPairWithBlockFromOtherNode(t *testing.T) {
	client := testClient(t,
		EndpointConfig{URL: "http://bad.test", RequestsPerSecond: 1000},
		EndpointConfig{URL: "http://good.test", RequestsPerSecond: 1000},
	)
	client.httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		height := req.URL.Query().Get("height")
		if height == "10" {
			return sampleBlock(testChain, height, testAnchor), nil
		}
		if req.URL.Path == "/block" {
			hash := testBlockHash
			if req.URL.Host == "bad.test" {
				hash = otherBlockHash
			}
			return sampleBlock(testChain, height, hash), nil
		}
		if req.URL.Host == "bad.test" {
			return response(fmt.Sprintf(`{"height":%s,"txs_results":null}`, height)), nil
		}
		return response(fmt.Sprintf(`{"height":%s,"txs_results":[{}]}`, height)), nil
	})
	block, err := client.Block(context.Background(), 21)
	if err != nil || block.Hash != testBlockHash {
		t.Fatalf("expected complete good endpoint pair, got %+v, %v", block, err)
	}
}

func TestConcurrentRequestsUseSeparateNodeBudgets(t *testing.T) {
	client := testClient(t,
		EndpointConfig{URL: "http://slow.test", RequestsPerSecond: 50, MaxInFlight: 1},
		EndpointConfig{URL: "http://fast.test", RequestsPerSecond: 1000, MaxInFlight: 2},
	)
	type measurements struct {
		requests []time.Time
		inFlight int
		max      int
	}
	var mu sync.Mutex
	stats := map[string]*measurements{"slow.test": {}, "fast.test": {}}
	client.httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		nodeStats := stats[req.URL.Host]
		mu.Lock()
		nodeStats.requests = append(nodeStats.requests, time.Now())
		nodeStats.inFlight++
		nodeStats.max = max(nodeStats.max, nodeStats.inFlight)
		mu.Unlock()
		defer func() {
			mu.Lock()
			nodeStats.inFlight--
			mu.Unlock()
		}()
		time.Sleep(12 * time.Millisecond)
		height := req.URL.Query().Get("height")
		if height == "10" {
			return sampleBlock(testChain, height, testAnchor), nil
		}
		if req.URL.Path == "/block" {
			return sampleBlock(testChain, height, testBlockHash), nil
		}
		return response(fmt.Sprintf(`{"height":%s,"txs_results":[{}]}`, height)), nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	const work = 10
	done := make(chan error, work)
	for i := range work {
		go func() {
			_, err := client.Block(ctx, int64(20+i))
			done <- err
		}()
	}
	for range work {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if stats["slow.test"].max != 1 || stats["fast.test"].max != 2 {
		t.Fatalf("observed concurrency slow=%d fast=%d, expected 1 and 2", stats["slow.test"].max, stats["fast.test"].max)
	}
	for i, started := range stats["slow.test"].requests[1:] {
		if delta := started.Sub(stats["slow.test"].requests[i]); delta < 19*time.Millisecond {
			t.Fatalf("slow node starts separated by %s, want at least 19ms", delta)
		}
	}
}

func TestWatchEmitsHeightAfterSubscription(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Skipf("loopback unavailable for WebSocket fixture: %v", err)
	}
	defer listener.Close()
	upgrader := websocket.Upgrader{}
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		var subscription map[string]any
		if err := conn.ReadJSON(&subscription); err != nil {
			return
		}
		if subscription["method"] != "subscribe" {
			return
		}
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"result":{}}`))
		_ = conn.WriteMessage(websocket.TextMessage, fmt.Appendf(nil,
			`{"result":{"query":%q,"data":{"value":{"block":{"header":{"chain_id":%q,"height":"42"}}}}}}`, newBlockQuery, testChain))
	})}
	defer server.Close()
	go func() { _ = server.Serve(listener) }()
	client := testClient(t, EndpointConfig{URL: "http://" + listener.Addr().String(), RequestsPerSecond: 1000})
	client.httpClient.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return sampleBlock(testChain, "10", testAnchor), nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var got int64
	_ = client.Watch(ctx, func(height int64) {
		got = height
		cancel()
	})
	if got != 42 {
		t.Fatalf("NewBlock height=%d, want 42", got)
	}
}
