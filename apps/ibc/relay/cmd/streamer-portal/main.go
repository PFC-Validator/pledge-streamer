// Streamer Portal serves an independent public IBC view, or a private
// reader-local mTLS bridge. Neither mode has a transaction signer.
package main

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
)

//go:embed web/*
var assets embed.FS

var logoPath = regexp.MustCompile(`^/logos/[a-f0-9]{16}\.(png|svg)$`)

type WalletChain struct {
	ID         string        `json:"id"`
	Name       string        `json:"name"`
	Symbol     string        `json:"symbol"`
	Rest       string        `json:"rest"`
	Prefix     string        `json:"prefix"`
	Denom      string        `json:"denom"`
	Decimals   int           `json:"decimals"`
	GasPrice   string        `json:"gasPrice"`
	MaxFee     string        `json:"maxFee,omitempty"`
	FeeAddress string        `json:"feeAddress,omitempty"`
	Routes     []WalletRoute `json:"routes"`
}
type WalletRoute struct {
	Destination string `json:"destination"`
	Channel     string `json:"channel"`
}
type portalConfig struct {
	RelayGaps      []relayGap              `json:"relay_gaps,omitempty"`
	RelayChannels  []relayChannel          `json:"relay_channels,omitempty"`
	OperatorFile   string                  `json:"operator_file,omitempty"`
	Counterparties []counterparty          `json:"counterparties,omitempty"`
	Environment    string                  `json:"environment"`
	Feeds          []Feed                  `json:"feeds"`
	History        string                  `json:"history"`
	Chains         []WalletChain           `json:"chains"`
	Routes         []ibc.Route             `json:"routes"`
	Recovery       map[string]RecoveryNode `json:"recovery"`
	Bridge         *Bridge                 `json:"bridge"`
}

func portal(ctx context.Context, c portalConfig, demo bool) (http.Handler, error) {
	if c.Environment != "mainnet" && c.Environment != "testnet" {
		return nil, errors.New("select mainnet or testnet")
	}
	ids := map[string]bool{}
	origins := ""
	for _, ch := range c.Chains {
		if ch.ID == "" || ids[ch.ID] || len(ch.Routes) > 0 {
			return nil, errors.New("unique chains and top-level routes required")
		}
		ids[ch.ID] = true
		if ch.Rest != "" {
			u, e := url.Parse(ch.Rest)
			if e != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || strings.ContainsAny(u.Host, " ;*'") {
				return nil, errors.New("invalid HTTPS REST service")
			}
			origins += " https://" + u.Host
		}
	}
	for i, ch := range c.Chains {
		if len(c.Routes) > 0 {
			var paths []ibc.Route
			for _, r := range c.Routes {
				if r.A.PortID() != "transfer" || r.B.PortID() != "transfer" {
					return nil, errors.New("portal wallet routes must use transfer ports")
				}
				if !ids[r.A.Chain] || !ids[r.B.Chain] {
					return nil, errors.New("unknown route endpoint")
				}
				if r.B.Chain == ch.ID {
					r.A, r.B = r.B, r.A
				}
				if r.A.Chain == ch.ID {
					paths = append(paths, r)
					c.Chains[i].Routes = append(c.Chains[i].Routes, WalletRoute{r.B.Chain, r.A.Channel})
				}
			}
			if len(paths) > 0 {
				if _, err := ibc.New(ch.ID, paths); err != nil {
					return nil, err
				}
			}
		}
	}
	for _, f := range c.Feeds {
		if !ids[f.Chain] {
			return nil, errors.New("feed missing public chain metadata")
		}
		for _, u := range append([]string{f.Observations}, f.Races...) {
			if u != "" {
				if err := checkFeedOrigin(u, f.TLS); err != nil {
					return nil, err
				}
			}
		}
	}
	a, e := NewAnalytics(c.Feeds, c.History)
	if e != nil {
		return nil, e
	}
	a.owners, e = readDirectory(c.OperatorFile, ids)
	if e != nil {
		return nil, e
	}
	a.setRoutes(c.Routes)
	if err := a.setRelayChannels(c.RelayChannels); err != nil {
		return nil, err
	}
	if err := a.setRelayGaps(c.RelayGaps); err != nil {
		return nil, err
	}
	if e := a.setCounterparties(c.Counterparties); e != nil {
		return nil, e
	}
	if !demo {
		if e := a.loadDiscovery(); e != nil {
			return nil, e
		}
	}
	mux := http.NewServeMux()
	var recoverable []string
	if demo {
		seedDemo(a, c)
	} else {
		for id, node := range c.Recovery {
			if !ids[id] {
				return nil, errors.New("unknown recovery node")
			}
			for _, chain := range c.Chains {
				if chain.ID == id && chain.Prefix != node.Prefix {
					return nil, errors.New("recovery prefix mismatch")
				}
			}
			recoverable = append(recoverable, id)
		}
		if len(c.Recovery) > 0 {
			h, err := newRecovery(c.Recovery, c.Routes)
			if err != nil {
				return nil, err
			}
			mux.Handle("POST /api/recovery", h)
		}
		go a.Run(ctx)
	}
	mux.Handle("GET /api/stats", a)
	mux.Handle("GET /metrics", a)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) })
	pub, _ := json.Marshal(map[string]any{"environment": c.Environment, "demo": demo, "chains": c.Chains, "recovery": recoverable})
	mux.HandleFunc("GET /api/config", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write(pub)
	})
	if err := chainPages(mux, a.feeds, c.Chains, c.Environment, demo); err != nil {
		return nil, err
	}
	web, _ := fs.Sub(assets, "web")
	files := http.FileServer(http.FS(web))
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		if logoPath.MatchString(r.URL.Path) {
			w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; sandbox")
			// Bundled logos have content-addressed names.
			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		} else if r.URL.Path == "/logos" || (r.URL.Path != "/" && strings.Contains(r.URL.Path[1:], "/")) {
			http.NotFound(w, r)
			return
		}
		files.ServeHTTP(w, r)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'; connect-src 'self'"+origins)
		mux.ServeHTTP(w, r)
	}), nil
}

func run() error {
	addr := flag.String("listen", "127.0.0.1:8080", "HTTP listener (HTTPS for bridge)")
	path := flag.String("config", "", "server-only JSON profile")
	demo := flag.Bool("demo", false, "illustrative data, no wallets or network access")
	flag.Parse()
	if (*path != "") == *demo {
		return errors.New("specify either -demo or -config")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var cfg portalConfig
	if *demo {
		cfg = demoConfig()
	} else {
		b, e := os.ReadFile(*path)
		if e != nil {
			return e
		}
		dec := json.NewDecoder(strings.NewReader(string(b)))
		dec.DisallowUnknownFields()
		if !json.Valid(b) {
			return errors.New("invalid JSON")
		}
		if e := dec.Decode(&cfg); e != nil {
			return e
		}
	}
	srv := &http.Server{Addr: *addr, ReadHeaderTimeout: 4 * time.Second, ReadTimeout: 12 * time.Second, WriteTimeout: 40 * time.Second, IdleTimeout: 40 * time.Second, MaxHeaderBytes: 16384}
	var err error
	if cfg.Bridge != nil {
		if len(cfg.Feeds)+len(cfg.Recovery)+len(cfg.Chains) > 0 {
			return errors.New("dedicated bridge profile required")
		}
		srv.TLSConfig, err = transportTLS(cfg.Bridge.TLS)
		if err != nil {
			return err
		}
		srv.Handler, err = bridgeHandler(*cfg.Bridge)
	} else {
		srv.Handler, err = portal(ctx, cfg, *demo)
	}
	if err != nil {
		return err
	}
	go func() {
		<-ctx.Done()
		end, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		_ = srv.Shutdown(end)
	}()
	log.Printf("Streamer IBC portal listening on %s (demo=%t, private bridge=%t)", *addr, *demo, cfg.Bridge != nil)
	if cfg.Bridge != nil {
		return srv.ListenAndServeTLS("", "")
	}
	return srv.ListenAndServe()
}
func main() {
	if err := run(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(fmt.Errorf("portal: %w", err))
	}
}
