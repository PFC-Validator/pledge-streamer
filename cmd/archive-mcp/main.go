// Command archive-mcp exposes a bounded set of Phoenix archive reads over MCP.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"golang.org/x/time/rate"
)

const (
	maxRequest  = 16 << 10
	maxResponse = 64 << 10
	origin      = "https://mcp.phoenix.pfc.zone"
)

type archive struct {
	endpoint string
	client   *http.Client
	budget   *rate.Limiter
	active   chan struct{}
}

func newArchive(endpoint string, readsPerSecond, burst int) (*archive, error) {
	if readsPerSecond < 1 || burst < 1 {
		return nil, errors.New("graphql-rps and graphql-burst must be positive")
	}
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.Path != "/graphql" || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("expected a fixed HTTP(S) /graphql endpoint")
	}
	return &archive{
		endpoint: endpoint,
		client: &http.Client{
			Timeout:       10 * time.Second,
			Transport:     &http.Transport{MaxConnsPerHost: 1, IdleConnTimeout: 15 * time.Second, MaxResponseHeaderBytes: 16 << 10},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		// Leave capacity on the shared GraphQL proxy for non-MCP callers.
		budget: rate.NewLimiter(rate.Limit(readsPerSecond), burst),
		active: make(chan struct{}, 1),
	}, nil
}

var errUnavailable = errors.New("Phoenix archive unavailable or query failed")
var errBusy = errors.New("archive busy, retry later")

func (a *archive) query(ctx context.Context, query string, variables any) (map[string]any, error) {
	select {
	case a.active <- struct{}{}:
		defer func() { <-a.active }()
	default:
		return nil, errBusy
	}
	if !a.budget.Allow() {
		return nil, errBusy
	}
	body, err := json.Marshal(map[string]any{"query": query, "variables": variables})
	if err != nil || len(body) > maxRequest {
		return nil, errors.New("invalid query parameters")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, errUnavailable
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client.Do(req)
	if err != nil {
		return nil, errUnavailable
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusTooManyRequests {
		return nil, errBusy
	}
	if resp.StatusCode != http.StatusOK {
		return nil, errUnavailable
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil {
		return nil, errUnavailable
	}
	if len(raw) > maxResponse {
		return nil, errors.New("result too large, narrow the request or use the GraphQL API")
	}
	var result struct {
		Data   map[string]any    `json:"data"`
		Errors []json.RawMessage `json:"errors"`
	}
	if json.Unmarshal(raw, &result) != nil || len(result.Errors) != 0 {
		return nil, errUnavailable
	}
	meta, ok := result.Data["archive"].(map[string]any)
	if !ok || meta["chainId"] != "phoenix-1" || meta["slug"] != "phoenix-1" || meta["incarnation"] != float64(1) {
		return nil, errUnavailable
	}
	return result.Data, nil
}

func (a *archive) handler() http.Handler {
	s := a.server()
	stream := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return s }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	slots := make(chan struct{}, 8)
	mux.HandleFunc("POST /mcp", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if origins := r.Header.Values("Origin"); len(origins) > 0 && (len(origins) != 1 || origins[0] != origin) {
			http.Error(w, "forbidden origin", http.StatusForbidden)
			return
		}
		if r.ContentLength > maxRequest {
			http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			http.Error(w, "busy", http.StatusTooManyRequests)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxRequest)
		stream.ServeHTTP(w, r)
	})
	return mux
}

func main() {
	listen := flag.String("listen", "127.0.0.1:8090", "HTTP listen address")
	upstream := flag.String("graphql-url", "https://graphql.phoenix.pfc.zone/graphql", "Phoenix GraphQL endpoint")
	readsPerSecond := flag.Int("graphql-rps", 1, "upstream GraphQL reads per second per process")
	burst := flag.Int("graphql-burst", 2, "maximum burst of upstream GraphQL reads per process")
	flag.Parse()
	a, err := newArchive(*upstream, *readsPerSecond, *burst)
	if err != nil {
		log.Fatal(err)
	}
	server := &http.Server{Addr: *listen, Handler: a.handler(),
		ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 18 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	done := make(chan struct{})
	go func() {
		<-ctx.Done()
		drain, cancel := context.WithTimeout(context.Background(), 18*time.Second)
		defer cancel()
		if err := server.Shutdown(drain); err != nil {
			log.Print("drain timed out")
		}
		close(done)
	}()
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
	<-done
}
