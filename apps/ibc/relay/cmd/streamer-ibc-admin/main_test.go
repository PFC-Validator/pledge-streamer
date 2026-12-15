package main

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func fixture(t *testing.T) *server {
	t.Helper()
	s := &server{path: filepath.Join(t.TempDir(), "journal"), host: "127.0.0.1:8890"}
	s.current = fleet{At: time.Now(), Scanned: time.Now(), Pairs: [][2]string{{"one", "two"}}}
	for _, id := range []string{"one", "two"} {
		s.cfg.Networks = append(s.cfg.Networks, network{ID: id, Name: id, Denom: "utest", MaxFee: 7, Socket: "/tmp/" + id})
		s.current.Nodes = append(s.current.Nodes, node{ID: id, MaxFee: "7", Denom: "utest", Signer: true})
	}
	return s
}
func TestAdminProfile(t *testing.T) {
	b, e := os.ReadFile("../../examples/admin.json")
	if e != nil {
		t.Fatal(e)
	}
	var c config
	if e = json.Unmarshal(b, &c); e != nil {
		t.Fatal(e)
	}
	if e = validate(c); e != nil {
		t.Fatal(e)
	}
	c.Pairs = append(c.Pairs, [2]string{"provider", "osmosis-1"})
	if validate(c) == nil {
		t.Fatal("mixed testnet with mainnet")
	}
	c.Pairs = nil
	c.Networks[0].Feed = "http://example.org:80"
	if validate(c) == nil {
		t.Fatal("accepted external reader")
	}
}
func TestPlanAuthAndJournal(t *testing.T) {
	s := fixture(t)
	call := func(origin, body string) int {
		r := httptest.NewRequest("POST", "http://"+s.host+"/api/request", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("X-Streamer", "admin")
		r.Header.Set("Origin", origin)
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		return w.Code
	}
	draft := `{"Command":"draft","Intent":{"Action":"open","From":"one","To":"two"}}`
	if call("http://other", draft) != 403 || call("http://"+s.host, draft) != 200 || call("http://"+s.host, draft) != 409 {
		t.Fatal("origin or duplicate handling")
	}
	if call("http://"+s.host, `{"Command":"execute","ID":"`+s.jobs[0].ID+`"}`) != 403 {
		t.Fatal("unauthorized")
	}
	if _, e := s.change(t.Context(), "cancel", intent{}, s.jobs[0].ID); e != nil {
		t.Fatal(e)
	}
	raw, err := os.ReadFile(s.path)
	var saved []job
	if err != nil || json.Unmarshal(raw, &saved) != nil || len(saved) != 1 || saved[0].State != "Cancelled" {
		t.Fatal("journal")
	}
}
func TestCappedAdapterAndAmbiguousDispatch(t *testing.T) {
	s := fixture(t)
	s.token = "enabled"
	var submitted atomic.Int32
	for k, n := range s.cfg.Networks {
		file := filepath.Join(t.TempDir(), "a")
		ln, err := net.Listen("unix", file)
		if err != nil {
			t.Fatal(err)
		}
		s.cfg.Networks[k].Socket = file
		srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var q struct {
				Local string
				Plan  job
			}
			if json.NewDecoder(r.Body).Decode(&q) != nil || q.Local != n.ID || len(q.Plan.Budgets) != 2 || q.Plan.Budgets[k].Limit != "7" || q.Plan.ID != r.Header.Get("Idempotency-Key") {
				t.Error("wrong policy")
				w.WriteHeader(400)
				return
			}
			v := report{ID: q.Plan.ID, Chain: n.ID, State: "ready"}
			switch r.URL.Path {
			case "/v1/ibc/prepare":
			case "/v1/ibc/execute":
				submitted.Add(1)
				if k == 1 {
					w.WriteHeader(503)
					return
				}
				v.State = "pending"
			case "/v1/ibc/status":
				v.State = "confirmed"
				v.Hashes = []string{strings.Repeat("a", 64)}
			default:
				t.Error("unexpected path")
				w.WriteHeader(400)
				return
			}
			json.NewEncoder(w).Encode(v)
		})}
		go srv.Serve(ln)
		t.Cleanup(func() { srv.Close() })
	}
	j, e := s.change(t.Context(), "draft", intent{Action: "open", From: "one", To: "two"}, "")
	if e != nil {
		t.Fatal(e)
	}
	s.current.Nodes[0].MaxFee = "10"
	if _, e = s.change(t.Context(), "execute", intent{}, j.ID); e == nil {
		t.Fatal("accepted changed budget")
	}
	s.current.Nodes[0].MaxFee = "7"
	j, e = s.change(t.Context(), "execute", intent{}, j.ID)
	if e != nil || j.State != "Reconciling" {
		t.Fatal(j, e)
	}
	if _, e = s.change(t.Context(), "execute", intent{}, j.ID); e == nil {
		t.Fatal("duplicate dispatch")
	}
	j, e = s.change(t.Context(), "status", intent{}, j.ID)
	if e != nil || j.State != "Confirmed" || submitted.Load() != 2 {
		t.Fatal(j, e)
	}
}
func TestPacketEvidenceAndTimeout(t *testing.T) {
	const data = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/packet_commitments"):
			items := []map[string]string{}
			for _, id := range []string{"3", "4", "5"} {
				items = append(items, map[string]string{"port_id": "transfer", "channel_id": "channel-1", "data": data, "sequence": id})
			}
			json.NewEncoder(w).Encode(map[string]any{"pagination": map[string]string{}, "commitments": items})
		case strings.HasSuffix(r.URL.Path, "/unreceived_packets"):
			ioBody := `{"sequences":["3"]}`
			w.Write([]byte(ioBody))
		case strings.HasSuffix(r.URL.Path, "/packet_acknowledgements"):
			w.Write([]byte(`{"acknowledgements":[{"sequence":"4","data":"` + data + `","port_id":"transfer","channel_id":"channel-2"}]}`))
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	a, b := endpoint{Chain: "one", Channel: "channel-1", Status: "Active"}, endpoint{Chain: "two", Channel: "channel-2", Status: "Active"}
	list, warn := pending(t.Context(), a, b, srv.URL, srv.URL)
	if len(list) != 3 || warn != "" || list[0].State != "Receive or timeout" || list[1].State != "Relay acknowledgement" || list[2].State != "Received · no ack hash" {
		t.Fatal(list, warn)
	}
	s := fixture(t)
	s.current.Links = []link{{Ends: [2]endpoint{a, b}, Open: true, Pending: list}}
	i := intent{"recover", "one", "two", "channel-1", "3"}
	if _, e := s.plan(i, time.Now()); e != nil {
		t.Fatal(e)
	}
	for _, id := range []string{"4", "5", "6"} {
		i.Sequence = id
		if _, e := s.plan(i, time.Now()); e == nil {
			t.Fatal("recovered without non-receipt candidate")
		}
	}
	i.Sequence = "4"
	i.Action = "ack"
	if _, e := s.plan(i, time.Now()); e != nil {
		t.Fatal(e)
	}
	s.current.Links[0].Ends[0].Status = "Expired"
	if _, e := s.plan(i, time.Now()); e == nil {
		t.Fatal("expired client accepted")
	}
}

func TestEmbeddedModeRequiresFreshReaderEvidence(t *testing.T) {
	const chain = "pledgeway-rehearsal-1"
	for _, tc := range []struct {
		provider string
		age      time.Duration
		want     string
	}{{"embedded", 0, "embedded"}, {"remote", 0, "ibc-only"}, {"embedded", time.Hour, "ibc-only"}} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/status" {
				json.NewEncoder(w).Encode(map[string]any{"provider": tc.provider, "chain_id": chain, "verified_height": 123, "verified_store_height": 122, "block_time": time.Now().Add(-tc.age)})
				return
			}
			json.NewEncoder(w).Encode(map[string]any{"chain_id": chain, "blocks": []map[string]int64{{"height": 122, "seen_ms": time.Now().UnixMilli()}}})
		}))
		n, _ := pollNode(t.Context(), network{ID: chain, Testnet: true, Mode: "ibc-only", Feed: srv.URL})
		srv.Close()
		if n.Mode != tc.want || (n.Problem != "") != (tc.age != 0) {
			t.Fatal(n)
		}
	}
}

func TestEmbeddedTestnetConsole(t *testing.T) {
	for _, tc := range []struct{ chain, mode string }{{"osmo-test-5", "proof-only"}, {"provider", "ibc-only"}} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/status":
				json.NewEncoder(w).Encode(map[string]any{"provider": "embedded", "chain_id": tc.chain, "verified_height": 123, "verified_store_height": 122, "block_time": time.Now()})
			case "/ibc/observations":
				json.NewEncoder(w).Encode(map[string]any{"chain_id": tc.chain, "blocks": []map[string]int64{{"height": 122, "seen_ms": time.Now().UnixMilli()}}})
			default:
				http.NotFound(w, r)
			}
		}))
		n, snap := pollNode(t.Context(), network{ID: tc.chain, Testnet: true, Mode: tc.mode, Feed: srv.URL})
		srv.Close()
		if n.Mode != "embedded" || n.Problem != "" || len(snap.Blocks) != 1 || n.Height != 123 {
			t.Fatal(n, snap)
		}
	}
}
