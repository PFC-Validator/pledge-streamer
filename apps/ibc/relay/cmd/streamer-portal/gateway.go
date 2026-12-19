package main

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"time"
)

// A dedicated CA per deployment. Never use the relay signer or mesh credentials.
func transportTLS(dir string) (*tls.Config, error) {
	if !filepath.IsAbs(dir) {
		return nil, errors.New("TLS identity directory must be absolute")
	}
	root, err := os.ReadFile(filepath.Join(dir, "ca.crt"))
	if err != nil {
		return nil, err
	}
	ca := x509.NewCertPool()
	if !ca.AppendCertsFromPEM(root) {
		return nil, errors.New("invalid portal CA")
	}
	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"))
	if err != nil {
		return nil, err
	}
	return &tls.Config{RootCAs: ca, ClientCAs: ca, Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13, ClientAuth: tls.RequireAndVerifyClientCert}, nil
}
func feedClient(f Feed) (*http.Client, error) {
	tr := &http.Transport{IdleConnTimeout: 30 * time.Second, MaxConnsPerHost: 12, MaxResponseHeaderBytes: 1 << 16}
	if f.TLS != "" {
		c, e := transportTLS(f.TLS)
		if e != nil {
			return nil, e
		}
		tr.TLSClientConfig = c
	}
	return &http.Client{Timeout: 8 * time.Second, Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, nil
}

type Bridge struct {
	LocalDiscovery    bool   `json:"local_discovery,omitempty"`
	HistoricalSamples bool   `json:"historical_memo_samples,omitempty"`
	ExecutionRPC      string `json:"execution_rpc,omitempty"`
	Chain             string `json:"chain"`
	RPC               string `json:"rpc"`
	Observer          string `json:"observer"`
	TLS               string `json:"tls"`
	Races             []int  `json:"races"`
}

// The reader-side bridge is a separate process. Only named read methods and
// explicitly configured local history ports are reachable.
func bridgeHandler(b Bridge) (http.Handler, error) {
	mux := http.NewServeMux()
	client, _ := feedClient(Feed{})
	var tap func(ibc.Snapshot)
	if b.LocalDiscovery {
		d, err := newLocalDiscovery(b.Chain, b.RPC, client)
		if err != nil {
			return nil, err
		}
		d.obs.RegisterDiscovery(mux)
		tap = d.offer
	} else {
		mux.HandleFunc("GET /ibc/discovery", proxyDiscovery(b, client))
	}
	reader, e := relay.PortalReaderWithTap(b.Chain, b.RPC, b.Observer, tap)
	if e != nil {
		return nil, e
	}
	mux.Handle("/", reader)
	memos, err := newMemoReader(b, client)
	if err != nil {
		return nil, err
	}
	used := map[int]bool{}
	for _, port := range b.Races {
		if port < 1024 || port > 65535 || used[port] {
			return nil, errors.New("invalid race port")
		}
		used[port] = true
		mux.HandleFunc(fmt.Sprintf("GET /races/%d", port), func(w http.ResponseWriter, r *http.Request) {
			var in raceInput
			if fetchJSON(r.Context(), client, fmt.Sprintf("http://127.0.0.1:%d/races", port), &in) != 200 || in.Chain != b.Chain || in.Mode != "unsigned" || len(in.Rows) > 1024 {
				http.Error(w, "history unavailable", 503)
				return
			}
			memos.attach(r.Context(), &in)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(in)
		})
	}
	return mux, nil
}

func checkFeedOrigin(raw, dir string) error {
	u, e := url.Parse(raw)
	if e != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.RawQuery != "" {
		return errors.New("invalid feed URL")
	}
	if dir != "" && u.Scheme == "https" {
		return nil
	}
	if dir == "" && u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback() {
		return nil
	}
	return errors.New("feed requires numeric loopback HTTP or mutual TLS")
}
