package comet38

import (
	"bytes"
	"context"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/cometbft/cometbft/mempool"
	"github.com/cometbft/cometbft/proxy"
	rpcclient "github.com/cometbft/cometbft/rpc/client"
	rpchttp "github.com/cometbft/cometbft/rpc/client/http"
	"github.com/cometbft/cometbft/rpc/core"
	"github.com/cometbft/cometbft/types"
)

type relayQueries struct {
	proxy.AppConnQuery
	calls atomic.Int32
}

func (q *relayQueries) Query(_ context.Context, req *abci.RequestQuery) (*abci.ResponseQuery, error) {
	q.calls.Add(1)
	if req.Prove && req.Path != "/store/ibc/key" {
		panic("unexpected proof query")
	}
	return &abci.ResponseQuery{Key: req.Data, Value: []byte(req.Path), Height: req.Height}, nil
}

type relayPool struct {
	mempool.Mempool
	calls atomic.Int32
}

func (p *relayPool) CheckTx(_ types.Tx, cb func(*abci.ResponseCheckTx), _ mempool.TxInfo) error {
	p.calls.Add(1)
	cb(&abci.ResponseCheckTx{Code: 7})
	return nil
}

func TestRelayHandlerCometClient(t *testing.T) {
	queries := new(relayQueries)
	pool := new(relayPool)
	env := &core.Environment{ProxyAppQuery: queries, Mempool: pool}
	node := func(enabled bool) *rpchttp.HTTP {
		t.Helper()
		server := httptest.NewServer(RelayHandler(env, enabled))
		t.Cleanup(server.Close)
		rpc, err := rpchttp.New(server.URL, "/websocket")
		if err != nil {
			t.Fatal(err)
		}
		return rpc
	}
	rpc := node(false)
	for _, path := range []string{"/store/ibc/key", "/cosmos.auth.v1beta1.Query/AccountInfo", "/cosmos.tx.v1beta1.Service/Simulate"} {
		data := []byte{0xab, 0, 0xcd}
		opts := rpcclient.ABCIQueryOptions{Height: 42, Prove: path == "/store/ibc/key"}
		got, err := rpc.ABCIQueryWithOptions(t.Context(), path, data, opts)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got.Response.Key, data) || got.Response.Height != 42 || string(got.Response.Value) != path {
			t.Fatalf("bad query: %+v", got)
		}
	}
	if _, err := rpc.ABCIQuery(t.Context(), "/store/bank/key", []byte{1}); err == nil {
		t.Fatal("unrestricted ABCI query")
	}
	if _, err := rpc.NetInfo(t.Context()); err == nil {
		t.Fatal("unexpected net_info")
	}
	if queries.calls.Load() != 3 {
		t.Fatal("forbidden ABCI request reached application")
	}
	tx := types.Tx("test")
	if _, err := rpc.BroadcastTxSync(t.Context(), tx); err == nil || pool.calls.Load() != 0 {
		t.Fatal("read-only listener submitted tx")
	}
	rpc = node(true)
	if _, err := rpc.BroadcastTxAsync(t.Context(), tx); err == nil {
		t.Fatal("async broadcast allowed")
	}
	got, err := rpc.BroadcastTxSync(t.Context(), tx)
	if err != nil || got.Code != 7 || !bytes.Equal(got.Hash, tx.Hash()) || pool.calls.Load() != 1 {
		t.Fatalf("bad synchronous broadcast: %+v %v", got, err)
	}
}

func TestRelayHandlerRestrictions(t *testing.T) {
	handler := RelayHandler(&core.Environment{}, false)
	const good = `{"jsonrpc":"2.0","id":1,"method":"net_info","params":{}}`
	for _, tc := range []struct {
		method, path, body, addr, host, origin string
		want                                   int
	}{
		{"GET", "/", good, "", "", "", 405},
		{"POST", "/status", good, "", "", "", 404},
		{"POST", "/", good, "192.0.2.1:1", "", "", 403},
		{"POST", "/", good, "", "other.example", "", 403},
		{"POST", "/", good, "", "", "https://example.org", 403},
		{"POST", "/", "[" + good + "]", "", "", "", 400},
		{"POST", "/", strings.Repeat(" ", relayRequestLimit+1), "", "", "", 413},
	} {
		req := httptest.NewRequest(tc.method, "http://127.0.0.1"+tc.path, strings.NewReader(tc.body))
		req.RemoteAddr = "127.0.0.1:1234"
		if tc.addr != "" {
			req.RemoteAddr = tc.addr
		}
		if tc.host != "" {
			req.Host = tc.host
		}
		req.Header.Set("Origin", tc.origin)
		req.Header.Set("Content-Type", "application/json")
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, req)
		if recorder.Code != tc.want {
			t.Errorf("%s %s got %d want %d", tc.method, tc.path, recorder.Code, tc.want)
		}
	}
}

func TestStartRelay(t *testing.T) {
	env := new(core.Environment)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, addr := range []string{":0", "0.0.0.0:0", "[::]:0", "localhost:0", "192.0.2.1:0"} {
		if err := StartRelay(ctx, env, addr, false); err == nil {
			t.Fatalf("accepted %s", addr)
		}
	}
	done := make(chan error, 1)
	go func() { done <- StartRelay(ctx, env, "127.0.0.1:0", false) }()
	select {
	case err := <-done:
		t.Fatalf("early return: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("listener failed to stop")
	}
}

func TestStandbyLimits(t *testing.T) {
	q := new(relayQueries)
	server := httptest.NewServer(localHandler(&core.Environment{ProxyAppQuery: q}, false, true))
	defer server.Close()
	node, err := rpchttp.New(server.URL, "/websocket")
	if err != nil {
		t.Fatal(err)
	}
	opts := rpcclient.ABCIQueryOptions{Prove: true, Height: 99}
	if _, err = node.ABCIQueryWithOptions(t.Context(), "/store/ibc/key", []byte("nextChannelSequence"), opts); err != nil {
		t.Fatal(err)
	}
	if _, err = node.ABCIQueryWithOptions(t.Context(), "/store/ibc/key", []byte("other"), opts); err == nil {
		t.Fatal("arbitrary query allowed")
	}
	if _, err = node.ABCIQuery(t.Context(), "/cosmos.tx.v1beta1.Service/Simulate", []byte("tx")); err == nil {
		t.Fatal("simulation allowed")
	}
	if _, err = node.BroadcastTxSync(t.Context(), types.Tx("tx")); err == nil {
		t.Fatal("broadcast allowed")
	}
	if _, err = node.BlockResults(t.Context(), nil); err == nil {
		t.Fatal("unneeded block results allowed")
	}
	if q.calls.Load() != 1 {
		t.Fatal("unexpected application calls")
	}
}
