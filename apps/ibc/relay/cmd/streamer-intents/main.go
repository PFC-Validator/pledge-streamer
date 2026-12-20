// Command streamer-intents mirrors authenticated ICS-20 observations.
// It never signs or submits transactions.
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/proof"
	cmthttp "github.com/cometbft/cometbft/rpc/client/http"
	"github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
)

type config struct {
	Network, Chain, RPC, Admissions string
	External                        bool // Only H-1 results available at verified header H
	Paths                           []path
	Peers                           map[string]string // exact DNS SAN and service per network
}
type monitor struct {
	sent [256]sentPacket // owned by the block reader
	next int
	config
	b      book
	rpc    *cmthttp.HTTP
	client *http.Client
	queue  chan message
}

func (c config) validate() error {
	var routes []ibc.Route
	for _, p := range c.Paths {
		if p.Source == p.Destination || p.Source == "" || p.Destination == "" {
			return errors.New("invalid networks")
		}
		other := p.Source
		switch {
		case p.Source == c.Network && p.SrcChain == c.Chain:
			other = p.Destination
		case p.Destination == c.Network && p.DstChain == c.Chain:
		default:
			return errors.New("wrong local endpoint")
		}
		name := c.Peers[other]
		if name == "" {
			return errors.New("missing service identity")
		}
		for n, s := range c.Peers {
			if n != other && s == name {
				return errors.New("aliased identity")
			}
		}
		routes = append(routes, ibc.Route{A: ibc.End{Chain: p.SrcChain, Channel: p.Src}, B: ibc.End{Chain: p.DstChain, Channel: p.Dst}})
	}
	// Two opposite directions use a single channel mapping.
	seen := map[ibc.End]ibc.End{}
	var uniq []ibc.Route
	for _, r := range routes {
		if seen[r.A] != r.B {
			uniq = append(uniq, r)
			seen[r.A] = r.B
			seen[r.B] = r.A
		}
	}
	_, err := ibc.New(c.Chain, uniq)
	return err
}
func (c config) route(q types.Packet, send bool) (path, bool) {
	for _, p := range c.Paths {
		if (p.Source == c.Network) == send && p.matches(q) {
			return p, true
		}
	}
	return path{}, false
}
func (c config) accept(t *tls.ConnectionState, m message, now time.Time) bool {
	p, ok := c.route(m.Packet, false)
	if !ok || p != m.path || m.Block < 2 || t == nil || len(t.VerifiedChains) == 0 || len(t.PeerCertificates) == 0 || t.PeerCertificates[0].VerifyHostname(c.Peers[p.Source]) != nil {
		return false
	}
	switch m.Phase {
	case "hint", ibc.Acknowledge:
		return m.Height == 0 && len(m.Proof) == 0 && len(m.Root) == 0
	case "proof":
		// Root trust is the authenticated, configured network reader (embedded
		// consensus or pinned external light client), not an arbitrary relayer.
		return m.Height == m.Block+1 && m.HeaderTime != nil && fresh(*m.HeaderTime, now) && proof.VerifyPacket(m.Packet, m.Root, m.Proof) == nil
	}
	return false
}
func fresh(t, now time.Time) bool { return now.Sub(t) < 90*time.Second && t.Sub(now) < 10*time.Second }
func (s *monitor) receive(w http.ResponseWriter, r *http.Request) {
	at := time.Now().UTC()
	var m message
	s.b.Lock()
	ready := s.b.Height > 0 && fresh(s.b.Updated, at)
	s.b.Unlock()
	if !ready {
		http.Error(w, "syncing", 503)
		return
	}
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 300<<10)).Decode(&m) != nil || !s.accept(r.TLS, m, at) {
		s.b.Lock()
		s.b.Rejected++
		s.b.Unlock()
		http.Error(w, "invalid source or evidence", 403)
		return
	}
	s.b.record(m, at, "")
	w.WriteHeader(204)
}
func (s *monitor) post(m message) {
	raw, _ := json.Marshal(m)
	for i := 0; i < 3; i++ {
		if i > 0 {
			time.Sleep(time.Duration(i) * 250 * time.Millisecond)
		}
		req, err := http.NewRequest("POST", "https://"+s.Peers[m.Destination]+":8820/packet", bytes.NewReader(raw))
		if err != nil {
			break
		}
		resp, err := s.client.Do(req)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 204 {
				s.b.Lock()
				s.b.Sent++
				s.b.Unlock()
				return
			}
		}
	}
	s.b.Lock()
	s.b.Failures++
	s.b.Unlock()
	log.Printf("delivery failed destination=%s phase=%s block=%d", m.Destination, m.Phase, m.Block)
}
func (s *monitor) enqueue(m message) {
	select {
	case s.queue <- m:
	default:
		s.b.Lock()
		s.b.Failures++
		s.b.Unlock()
	}
}
func main() {
	var c config
	if err := json.Unmarshal([]byte(os.Getenv("INTENT_CONFIG")), &c); err != nil {
		log.Fatal(err)
	}
	if err := c.validate(); err != nil {
		log.Fatal(err)
	}
	tc, err := (relay.Mesh{CA: "/tls/ca.crt", Cert: "/tls/tls.crt", Key: "/tls/tls.key"}).TLSConfig()
	if err != nil {
		log.Fatal(err)
	}
	node, err := cmthttp.NewWithClient(c.RPC, "/websocket", &http.Client{Timeout: 3 * time.Second})
	if err != nil {
		log.Fatal(err)
	}
	s := &monitor{config: c, queue: make(chan message, 128), rpc: node, client: &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{TLSClientConfig: tc.Clone()}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	s.b.status = status{Network: c.Network, Chain: c.Chain}
	s.b.rows = map[string]*row{}
	for range 4 {
		go func() {
			for m := range s.queue {
				s.post(m)
			}
		}()
	}
	local := http.NewServeMux()
	local.HandleFunc("GET /intents", s.b.serve)
	local.HandleFunc("GET /timings", s.b.serve)
	go func() {
		log.Fatal((&http.Server{Addr: "127.0.0.1:8819", Handler: local, ReadTimeout: 4 * time.Second, WriteTimeout: 5 * time.Second}).ListenAndServe())
	}()
	if c.Admissions != "" {
		go s.subscribe(false)
		if os.Getenv("OBSERVE_ENTRY") == "1" {
			go s.subscribe(true)
		}
		mux := http.NewServeMux()
		mux.HandleFunc("POST /packet", s.receive)
		go func() {
			log.Fatal((&http.Server{Addr: ":8820", TLSConfig: tc, Handler: mux, ReadTimeout: 4 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 90 * time.Second}).ListenAndServeTLS("", ""))
		}()
	}
	go func() {
		for range time.Tick(30 * time.Second) {
			s.b.Lock()
			d, _ := json.Marshal(s.b.status)
			s.b.Unlock()
			log.Printf("health %s", d)
		}
	}()
	s.follow(context.Background())
}
