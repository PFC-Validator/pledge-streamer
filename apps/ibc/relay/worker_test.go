package relay

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	rpc "github.com/cometbft/cometbft/rpc/client"
)

// Run the preparation fixtures through the same Comet JSON-RPC wire format and
// mutually authenticated transport as the worker, with ephemeral test identities.
func remoteFixture(t *testing.T, n Source, id string) *endpoint {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{SerialNumber: big.NewInt(1), IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, pub, priv)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	conf := &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: priv}}, RootCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots, MinVersion: tls.VersionTLS13}
	srv := httptest.NewUnstartedServer(peerHandler(n, func(ctx context.Context) (ibc.Snapshot, error) {
		return ibc.Snapshot{Chain: id, Blocks: []ibc.Clock{{Height: 3, Seen: time.Now().UnixMilli()}}}, nil
	}))
	srv.TLS = conf.Clone()
	srv.StartTLS()
	t.Cleanup(srv.Close)
	peer, err := connect(id, srv.URL, srv.URL, conf)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = peer.snapshot(t.Context()); err != nil {
		t.Fatal(err)
	}
	return peer
}

func TestReadonlyPeer(t *testing.T) {
	p := remoteFixture(t, nil, "phoenix-1")
	if _, err := p.BroadcastTxSync(t.Context(), []byte{1}); err == nil {
		t.Fatal("peer accepted broadcast")
	}
	if _, err := p.ABCIQueryWithOptions(t.Context(), "/cosmos.tx.v1beta1.Service/Simulate", []byte{1}, rpc.ABCIQueryOptions{Height: 1}); err == nil {
		t.Fatal("peer accepted simulation")
	}
	w := httptest.NewRecorder()
	peerHandler(nil, nil).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/ibc/observations", nil))
	if w.Code != 403 {
		t.Fatal(w.Code)
	}
	if validEndpoint("http://other:26657", true) || validEndpoint("http://other:8801", false) || validEndpoint("https://user@other:8801", false) {
		t.Fatal("bad endpoint")
	}
}

func TestReservationRestart(t *testing.T) {
	file := filepath.Join(t.TempDir(), "journal.json")
	v, err := openLedger(file, "phoenix-1", "test", 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = openLedger(file, "phoenix-1", "test", 1); err == nil {
		t.Fatal("accepted concurrent writer")
	}
	result := tx.Result{TimeoutHeight: 42, Fee: "2uluna"}
	if err = v.reserve("a", result); err != nil {
		t.Fatal(err)
	}
	v.lock.Close()
	if _, err = openLedger(file, "injective-1", "test", 1); err == nil {
		t.Fatal("journal belongs to different chain")
	}
	v, err = openLedger(file, "phoenix-1", "test", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer v.lock.Close()
	if v.Pending != "a" || v.Attempts["a"] != result {
		t.Fatal("reservation failed to survive restart")
	}
	v.Pending = ""
	if v.reserve("a", result) == nil || v.reserve("b", result) == nil {
		t.Fatal("reservation exceeded")
	}
}

func TestOwnershipAndRecovery(t *testing.T) {
	a, b := ibc.End{Chain: "injective-1", Channel: "channel-8"}, ibc.End{Chain: "osmosis-1", Channel: "channel-122"}
	ab, ba := ibc.Route{A: a, B: b}, ibc.Route{A: b, B: a}
	send := ibc.Event{Src: a, Dst: b, Height: 22, Sequence: "256", Kind: ibc.Send}
	x, y := ibc.Snapshot{Events: []ibc.Event{send}}, ibc.Snapshot{}
	if j := jobs(ba, y, x); len(j) != 1 || j[0].Kind != "recv" {
		t.Fatal(j)
	}
	if j := jobs(ab, x, y); len(j) != 1 || j[0].Kind != "timeout" {
		t.Fatal(j)
	}
	ack := send
	ack.Kind = ibc.WriteAck
	y.Events = []ibc.Event{ack}
	if j := jobs(ba, y, x); len(j) != 0 {
		t.Fatal(j)
	}
	// Ack can still be recovered after restart without the original send event.
	if j := jobs(ab, ibc.Snapshot{}, y); len(j) != 1 || j[0].Kind != "ack" {
		t.Fatal(j)
	}
	ack.Kind = ibc.Acknowledge
	x.Events = append(x.Events, ack)
	if j := jobs(ab, x, y); len(j) != 0 {
		t.Fatal(j)
	}
	cfg := Config{Chain: a.Chain, Routes: []ibc.Route{ab}, Peers: map[string]string{b.Chain: "https://foo:8810"}, Mesh: Mesh{Listen: ":8810"}}
	if _, err := cfg.validate(true); err == nil {
		t.Fatal("broadcast without signer")
	}
	if _, err := cfg.validate(false); err != nil {
		t.Fatal(err)
	}
}

func TestLocalAndMeshSeparation(t *testing.T) {
	snapshot := func(context.Context) (ibc.Snapshot, error) { return ibc.Snapshot{Chain: "example-1"}, nil }
	local, mesh := readOnlyHandler(nil, snapshot, true), peerHandler(nil, snapshot)
	for _, tc := range []struct {
		h                  http.Handler
		host, peer, origin string
		code               int
	}{
		{local, "127.0.0.1:8871", "127.0.0.1:2000", "", 200},
		{local, "127.0.0.1:8871", "192.0.2.1:2000", "", 403},
		{local, "127.0.0.1:8871", "127.0.0.1:2000", "https://example.org", 403},
		{local, "example.org:8871", "127.0.0.1:2000", "", 403},
		{mesh, "127.0.0.1:8871", "127.0.0.1:2000", "", 403},
	} {
		req := httptest.NewRequest("GET", "http://"+tc.host+"/ibc/observations", nil)
		req.RemoteAddr = tc.peer
		req.Header.Set("Origin", tc.origin)
		resp := httptest.NewRecorder()
		tc.h.ServeHTTP(resp, req)
		if resp.Code != tc.code {
			t.Errorf("host %s remote %s: got %d, want %d", tc.host, tc.peer, resp.Code, tc.code)
		}
	}
}
