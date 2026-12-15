package comet38

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"time"

	cmtbytes "github.com/cometbft/cometbft/libs/bytes"
	cmtjson "github.com/cometbft/cometbft/libs/json"
	"github.com/cometbft/cometbft/rpc/core"
	rpcserver "github.com/cometbft/cometbft/rpc/jsonrpc/server"
	rpctypes "github.com/cometbft/cometbft/rpc/jsonrpc/types"
	"github.com/cometbft/cometbft/types"
)

const relayRequestLimit = 2 << 20

// RelayHandler exposes the embedded Comet methods needed by the IBC relay.
// Serve on a dedicated loopback listener only. The explicitly enabled sync
// broadcast method forwards signed transactions to CheckTx, without signing.
func RelayHandler(env *core.Environment, broadcast bool) http.Handler {
	return localHandler(env, broadcast, false)
}

func localHandler(env *core.Environment, broadcast, standby bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peer, _, err := net.SplitHostPort(r.RemoteAddr)
		host := r.Host
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		if err != nil || !net.ParseIP(peer).IsLoopback() || (host != "localhost" && !net.ParseIP(host).IsLoopback()) || r.Header.Get("Origin") != "" {
			http.Error(w, "loopback only", http.StatusForbidden)
			return
		}
		if r.URL.EscapedPath() != "/" || r.URL.RawQuery != "" {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "POST required", http.StatusMethodNotAllowed)
			return
		}
		if mt, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); mt != "application/json" {
			http.Error(w, "JSON required", http.StatusUnsupportedMediaType)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, relayRequestLimit))
		if err != nil {
			http.Error(w, "invalid relay request body", http.StatusRequestEntityTooLarge)
			return
		}
		var req rpctypes.RPCRequest
		if err := json.Unmarshal(body, &req); err != nil || req.JSONRPC != "2.0" || req.ID == nil {
			http.Error(w, "single JSON-RPC request required", http.StatusBadRequest)
			return
		}
		ctx := &rpctypes.Context{JSONReq: &req, HTTPReq: r}
		response := relayCall(env, ctx, broadcast, standby)
		w.Header().Set("Cache-Control", "no-store")
		_ = rpcserver.WriteRPCResponseHTTP(w, response)
	})
}

// Decode only the named parameters used by Comet's HTTP client. A single
// request cannot trigger arbitrary RPC methods, REST routes or batch calls.
func relayCall(env *core.Environment, ctx *rpctypes.Context, broadcast, standby bool) rpctypes.RPCResponse {
	req := ctx.JSONReq
	var p struct {
		Height  *int64            `json:"height"`
		Page    *int              `json:"page"`
		PerPage *int              `json:"per_page"`
		Path    string            `json:"path"`
		Data    cmtbytes.HexBytes `json:"data"`
		Prove   bool              `json:"prove"`
		Tx      types.Tx          `json:"tx"`
	}
	invalid := func() rpctypes.RPCResponse {
		return rpctypes.RPCInvalidParamsError(req.ID, errors.New("invalid relay parameters"))
	}
	if len(req.Params) > 0 && cmtjson.Unmarshal(req.Params, &p) != nil {
		return invalid()
	}
	if p.Height != nil && *p.Height < 0 {
		return invalid()
	}
	if standby && req.Method != "commit" && !(req.Method == "abci_query" && p.Path == "/store/ibc/key" && string(p.Data) == "nextChannelSequence" && p.Prove && p.Height != nil && *p.Height > 1) {
		return rpctypes.RPCMethodNotFoundError(req.ID)
	}
	var result any
	var err error
	switch req.Method {
	case "status":
		result, err = env.Status(ctx)
	case "commit":
		result, err = env.Commit(ctx, p.Height)
	case "validators":
		result, err = env.Validators(ctx, p.Height, p.Page, p.PerPage)
	case "block":
		if !broadcast || p.Height == nil {
			return rpctypes.RPCMethodNotFoundError(req.ID)
		}
		result, err = env.Block(ctx, p.Height)
	case "block_results":
		result, err = env.BlockResults(ctx, p.Height)
	case "abci_query":
		switch p.Path {
		case "/store/ibc/key", "/cosmos.auth.v1beta1.Query/AccountInfo", "/cosmos.tx.v1beta1.Service/Simulate":
		default:
			return invalid()
		}
		if len(p.Data) == 0 || p.Prove && p.Path != "/store/ibc/key" {
			return invalid()
		}
		var height int64
		if p.Height != nil {
			height = *p.Height
		}
		result, err = env.ABCIQuery(ctx, p.Path, p.Data, height, p.Prove)
	case "broadcast_tx_sync":
		if !broadcast {
			return rpctypes.RPCMethodNotFoundError(req.ID)
		}
		if len(p.Tx) == 0 {
			return invalid()
		}
		result, err = env.BroadcastTxSync(ctx, p.Tx)
	default:
		return rpctypes.RPCMethodNotFoundError(req.ID)
	}
	if err != nil {
		return rpctypes.RPCInternalError(req.ID, err)
	}
	return rpctypes.NewRPCSuccessResponse(req.ID, result)
}

// StartRelay serves a dedicated local RPC listener until cancellation.
// A numeric loopback address is required to avoid wildcard and DNS binds.
func StartRelay(ctx context.Context, env *core.Environment, listen string, broadcast bool) error {
	return startLocal(ctx, env, listen, broadcast, false)
}

// StartStandby permits only committed headers and the IBC next-channel
// sequence proof. A standby worker never needs an account or a packet.
func StartStandby(ctx context.Context, env *core.Environment, listen string) error {
	return startLocal(ctx, env, listen, false, true)
}
func startLocal(ctx context.Context, env *core.Environment, listen string, broadcast, standby bool) error {
	addr, err := netip.ParseAddrPort(listen)
	if err != nil || !addr.Addr().IsLoopback() || addr.Addr().Zone() != "" {
		return errors.New("relay listener requires a numeric loopback address and port")
	}
	if env == nil {
		return errors.New("missing Comet environment")
	}
	listener, err := net.Listen("tcp", addr.String())
	if err != nil {
		return err
	}
	srv := &http.Server{
		Handler:           localHandler(env, broadcast, standby),
		ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	select {
	case err = <-done:
		return err
	case <-ctx.Done():
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(stop); err != nil {
			_ = srv.Close()
			return err
		}
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}
