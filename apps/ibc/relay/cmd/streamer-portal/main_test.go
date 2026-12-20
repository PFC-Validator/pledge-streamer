package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func testIdentities(t *testing.T) (string, string) {
	t.Helper()
	now := time.Now()
	caPub, caKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "portal test"}, IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign, NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour)}
	root, err := x509.CreateCertificate(rand.Reader, ca, ca, caPub, caKey)
	require.NoError(t, err)
	identity := func(usage x509.ExtKeyUsage) string {
		dir := t.TempDir()
		pub, key, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)
		leaf := &x509.Certificate{SerialNumber: big.NewInt(int64(usage) + 2), IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, ExtKeyUsage: []x509.ExtKeyUsage{usage}, KeyUsage: x509.KeyUsageDigitalSignature, NotBefore: ca.NotBefore, NotAfter: ca.NotAfter}
		cert, err := x509.CreateCertificate(rand.Reader, leaf, ca, pub, caKey)
		require.NoError(t, err)
		private, err := x509.MarshalPKCS8PrivateKey(key)
		require.NoError(t, err)
		for name, b := range map[string]pem.Block{"ca.crt": {Type: "CERTIFICATE", Bytes: root}, "tls.crt": {Type: "CERTIFICATE", Bytes: cert}, "tls.key": {Type: "PRIVATE KEY", Bytes: private}} {
			require.NoError(t, os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(&b), 0600))
		}
		return dir
	}
	return identity(x509.ExtKeyUsageServerAuth), identity(x509.ExtKeyUsageClientAuth)
}

func TestPortalBridgeMTLS(t *testing.T) {
	serverDir, clientDir := testIdentities(t)
	var body atomic.Value
	body.Store(`{"chain_id":"src","blocks":[]}`)
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ibc/observations":
			io.WriteString(w, body.Load().(string))
		case "/races":
			io.WriteString(w, `{"chain":"src","mode":"unsigned","races":[]}`)
		default:
			t.Errorf("unexpected upstream request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer local.Close()
	port := local.Listener.Addr().(*net.TCPAddr).Port
	h, err := bridgeHandler(Bridge{Chain: "src", RPC: local.URL, Observer: local.URL, Races: []int{port}})
	require.NoError(t, err)
	srv := httptest.NewUnstartedServer(h)
	srv.TLS, err = transportTLS(serverDir)
	require.NoError(t, err)
	srv.StartTLS()
	defer srv.Close()
	client, err := feedClient(Feed{TLS: clientDir})
	require.NoError(t, err)
	defer client.CloseIdleConnections()
	// Trust the server CA but omit the client identity.
	anonymous := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: srv.TLS.RootCAs, MinVersion: tls.VersionTLS13}}}
	_, err = anonymous.Get(srv.URL + "/ibc/observations")
	require.Error(t, err)
	for _, tc := range []struct {
		body string
		code int
	}{
		{`{"chain_id":"src","blocks":[]}`, 200},
		{`{"chain_id":"src","blocks":[{"height":1,"seen_ms":1}]}`, 200},
		{`{"chain_id":"other","blocks":[]}`, 503},
		{`{"chain_id":"src","blocks":"malformed"}`, 503},
	} {
		body.Store(tc.body)
		resp, err := client.Get(srv.URL + "/ibc/observations")
		require.NoError(t, err)
		require.Equal(t, tls.VersionTLS13, int(resp.TLS.Version))
		require.Equal(t, tc.code, resp.StatusCode)
		resp.Body.Close()
	}
	var races raceInput
	require.Equal(t, 200, fetchJSON(t.Context(), client, fmt.Sprintf("%s/races/%d", srv.URL, port), &races))
	require.Equal(t, "src", races.Chain)
	resp, err := client.Post(srv.URL+"/", "application/json", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"broadcast_tx_sync"}`))
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, 403, resp.StatusCode)
}

func TestPortalMainnetProfile(t *testing.T) {
	read := func(name string) portalConfig {
		b, err := os.ReadFile(filepath.Join("examples", name+".json"))
		require.NoError(t, err)
		var c portalConfig
		d := json.NewDecoder(bytes.NewReader(b))
		d.DisallowUnknownFields()
		require.NoError(t, d.Decode(&c))
		return c
	}
	c := read("mainnet")
	require.Len(t, c.Feeds, 4)
	require.Len(t, c.Recovery, 4)
	_, dir := testIdentities(t)
	c.History = filepath.Join(t.TempDir(), "private-history.json")
	for i, f := range c.Feeds {
		b := read("bridge-" + f.Chain).Bridge
		require.NotNil(t, b)
		require.Equal(t, f.Chain, b.Chain)
		_, err := bridgeHandler(*b)
		require.NoError(t, err)
		n := c.Recovery[f.Chain]
		require.Equal(t, n.RPC+"/ibc/observations", f.Observations)
		require.Equal(t, f.TLS, n.TLS)
		expected := []string{}
		for _, port := range b.Races {
			expected = append(expected, fmt.Sprintf("%s/races/%d", n.RPC, port))
		}
		require.ElementsMatch(t, expected, f.Races)
		n.TLS = dir
		c.Recovery[f.Chain] = n
		c.Feeds[i].TLS = dir
	}
	// Exercise the production mux and TLS profile without polling real readers.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	h, err := portal(ctx, c, false)
	require.NoError(t, err)
	request := func(method, path string, status int) string {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(method, path, nil))
		require.Equal(t, status, w.Code, path)
		require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
		for _, private := range []string{dir, c.History, "reader-", "/ibc/observations", "/races/"} {
			require.NotContains(t, w.Body.String()+w.Header().Get("Content-Security-Policy"), private)
		}
		return w.Body.String()
	}
	request("GET", "/healthz", 204)
	request("GET", "/", 200)
	request("GET", "/api/stats", 200)
	request("GET", "/metrics", 200)
	request("GET", "/ibc/observations", 404)
	request("GET", "/api/recovery", 404)
	request("POST", "/api/recovery", 415)
	var pub struct {
		Environment string        `json:"environment"`
		Chains      []WalletChain `json:"chains"`
		Recovery    []string      `json:"recovery"`
		Demo        bool          `json:"demo"`
	}
	d := json.NewDecoder(strings.NewReader(request("GET", "/api/config", 200)))
	d.DisallowUnknownFields()
	require.NoError(t, d.Decode(&pub))
	require.False(t, pub.Demo)
	require.Equal(t, "mainnet", pub.Environment)
	require.ElementsMatch(t, []string{"phoenix-1", "injective-1", "osmosis-1", "secret-4"}, pub.Recovery)
	require.Len(t, pub.Chains, 4)
	for _, chain := range pub.Chains {
		require.Len(t, chain.Routes, 3)
	}
}

func TestBundledMarks(t *testing.T) {
	h, err := portal(context.Background(), demoConfig(), true)
	require.NoError(t, err)
	for _, p := range []string{"/logos", "/logos/", "/logos/test.js", "/logos/foo/bar.png"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", p, nil))
		require.Equal(t, 404, w.Code)
	}
	entries, err := assets.ReadDir("web/logos")
	require.NoError(t, err)
	require.NotEmpty(t, entries)
	for _, e := range entries {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/logos/"+e.Name(), nil))
		require.Equal(t, 200, w.Code)
		require.Contains(t, w.Header().Get("Content-Type"), "image/")
		require.Contains(t, w.Header().Get("Content-Security-Policy"), "sandbox")
		require.Contains(t, w.Header().Get("Cache-Control"), "immutable")
	}
}
