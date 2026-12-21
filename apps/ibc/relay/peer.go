package relay

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	cbytes "github.com/cometbft/cometbft/libs/bytes"
	cjson "github.com/cometbft/cometbft/libs/json"
	rpc "github.com/cometbft/cometbft/rpc/client"
	cmthttp "github.com/cometbft/cometbft/rpc/client/http"
	server "github.com/cometbft/cometbft/rpc/jsonrpc/server"
	types "github.com/cometbft/cometbft/rpc/jsonrpc/types"
)

// Mesh uses a dedicated CA for worker certificates, with server DNS SANs and
// both clientAuth and serverAuth EKUs. No browser or system CA fallback.
type Mesh struct {
	Listen string `json:"listen"`
	CA     string `json:"ca"`
	Cert   string `json:"cert"`
	Key    string `json:"key"`
}

func (m Mesh) config() (*tls.Config, error) {
	ca, err := os.ReadFile(m.CA)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("invalid worker CA")
	}
	cert, err := tls.LoadX509KeyPair(m.Cert, m.Key)
	if err != nil {
		return nil, err
	}
	return &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}, RootCAs: roots, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert}, nil
}

func validEndpoint(raw string, local bool) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" || u.Port() == "" {
		return false
	}
	if local {
		return u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback()
	}
	return u.Scheme == "https"
}

type endpoint struct {
	*cmthttp.HTTP
	httpClient  *http.Client
	feed, chain string
}

func connect(chain, rpcURL, feed string, conf *tls.Config) (*endpoint, error) {
	if !validEndpoint(rpcURL, conf == nil) || !validEndpoint(feed, conf == nil) {
		return nil, errors.New("expected loopback HTTP for local nodes and HTTPS for peers")
	}
	client := &http.Client{Timeout: 6 * time.Second, Transport: &http.Transport{TLSClientConfig: conf, IdleConnTimeout: 60 * time.Second, MaxIdleConnsPerHost: 6, MaxResponseHeaderBytes: 1 << 16}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	node, err := cmthttp.NewWithClient(rpcURL, "/websocket", client)
	if err != nil {
		return nil, err
	}
	return &endpoint{node, client, feed + "/ibc/observations", chain}, nil
}
func (n *endpoint) readSnapshot(ctx context.Context) (ibc.Snapshot, error) {
	var s ibc.Snapshot
	req, err := http.NewRequestWithContext(ctx, "GET", n.feed, nil)
	if err != nil {
		return s, err
	}
	res, err := n.httpClient.Do(req)
	if err != nil {
		return s, err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return s, fmt.Errorf("observer HTTP %d", res.StatusCode)
	}
	buf, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
	if err != nil || len(buf) >= 1<<20 || json.Unmarshal(buf, &s) != nil || s.Chain != n.chain || len(s.Blocks) > ibc.MaxBlocks || len(s.Events) > ibc.MaxEvents {
		return s, errors.New("invalid or empty observer feed")
	}
	times := map[int64]int64{}
	for _, b := range s.Blocks {
		times[b.Height] = b.Seen
	}
	for _, e := range s.Events {
		if e.Seen <= 0 || times[e.Height] != e.Seen {
			return s, errors.New("event outside window")
		}
	}
	return s, nil
}

func (n *endpoint) snapshot(ctx context.Context) (ibc.Snapshot, error) {
	s, err := n.readSnapshot(ctx)
	if err != nil {
		return s, err
	}
	if len(s.Blocks) == 0 {
		return s, errors.New("invalid or empty observer feed")
	}
	last := s.Blocks[len(s.Blocks)-1]
	age := time.Since(time.UnixMilli(last.Seen))
	if last.Height < 1 || age > 30*time.Second || age < -2*time.Second {
		return s, errors.New("stale observation clock")
	}
	return s, nil
}

// peerHandler deliberately has no signer, simulation or broadcast method.
// Decode typed requests and reconstruct calls. Never tunnel a caller's body,
// headers, query URL, or batch through to the local Comet listener.
func peerHandler(node Source, snapshot func(context.Context) (ibc.Snapshot, error)) http.Handler {
	return readOnlyHandler(node, snapshot, false)
}

// The mesh always requires a verified client certificate. Only the dedicated
// numeric-loopback server can install the local variant.
func readOnlyHandler(node Source, snapshot func(context.Context) (ibc.Snapshot, error), local bool) http.Handler {
	return workerHandler(node, snapshot, local, nil)
}
func workerHandler(node Source, snapshot func(context.Context) (ibc.Snapshot, error), local bool, journal *ledger) http.Handler {
	mux := http.NewServeMux()
	if journal != nil {
		mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain; version=0.0.4")
			fmt.Fprint(w, journal.metrics.Load())
		})
	}
	mux.HandleFunc("GET /ibc/observations", func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		if raw := r.URL.Query().Get("after"); raw != "" && !local {
			h, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || h < 1 {
				http.Error(w, "bad cursor", 400)
				return
			}
			ctx = context.WithValue(ctx, afterHeight{}, h)
		}
		s, err := snapshot(ctx)
		if err != nil {
			http.Error(w, "feed unavailable", 503)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(s)
	})
	mux.HandleFunc("POST /{$}", func(w http.ResponseWriter, r *http.Request) {
		var req types.RPCRequest
		b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 8192))
		if err != nil || json.Unmarshal(b, &req) != nil || req.ID == nil || req.JSONRPC != "2.0" {
			http.Error(w, "invalid call", 400)
			return
		}
		var p struct {
			Page   *int            `json:"page"`
			Per    *int            `json:"per_page"`
			Height *int64          `json:"height"`
			Path   string          `json:"path"`
			Data   cbytes.HexBytes `json:"data"`
			Prove  bool            `json:"prove"`
		}
		if len(req.Params) > 0 && cjson.Unmarshal(req.Params, &p) != nil || p.Height != nil && *p.Height < 1 {
			http.Error(w, "invalid parameters", 400)
			return
		}
		ctx := r.Context()
		var result any
		switch req.Method {
		case "commit":
			result, err = node.Commit(ctx, p.Height)
		case "validators":
			result, err = node.Validators(ctx, p.Height, p.Page, p.Per)
		case "block_results":
			result, err = node.BlockResults(ctx, p.Height)
		case "abci_query":
			if p.Path != "/store/ibc/key" || len(p.Data) == 0 || len(p.Data) > 512 || p.Height == nil {
				http.Error(w, "IBC store only", 403)
				return
			}
			result, err = node.ABCIQueryWithOptions(ctx, p.Path, p.Data, rpc.ABCIQueryOptions{Height: *p.Height, Prove: p.Prove})
		default:
			http.Error(w, "read-only IBC peer", 403)
			return
		}
		if err != nil {
			if ctx.Err() == nil {
				var h int64
				if p.Height != nil {
					h = *p.Height
				}
				slog.Warn("relay read unavailable", "method", req.Method, "height", h, "prove", p.Prove, "error", err)
			}
			http.Error(w, "query unavailable", 502)
			return
		}
		_ = server.WriteRPCResponseHTTP(w, types.NewRPCSuccessResponse(req.ID, result))
	})
	slots := make(chan struct{}, 12)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if local {
			peer, _, e := net.SplitHostPort(r.RemoteAddr)
			host, _, err := net.SplitHostPort(r.Host)
			if e != nil || err != nil || !net.ParseIP(peer).IsLoopback() || !net.ParseIP(host).IsLoopback() || r.Header.Get("Origin") != "" {
				http.Error(w, "loopback only", 403)
				return
			}
		} else if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 {
			http.Error(w, "worker certificate required", 403)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			http.Error(w, "busy", 429)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		mux.ServeHTTP(w, r)
	})
}

// TLSConfig loads a dedicated mutual TLS trust domain.
func (m Mesh) TLSConfig() (*tls.Config, error) { return m.config() }
