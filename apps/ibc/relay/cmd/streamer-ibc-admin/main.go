// Streamer IBC operator console. No chain keys or generic RPC proxy.
package main

import (
	"context"
	"crypto/subtle"
	"embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
)

//go:embed index.html app.js style.css
var assets embed.FS

type server struct {
	cfg               config
	mu                sync.RWMutex
	current           fleet
	ops               sync.Mutex
	jobs              []job
	token, path, host string
}

func (s *server) snapshot() fleet { s.mu.RLock(); defer s.mu.RUnlock(); return s.current }
func (s *server) monitor(ctx context.Context) {
	go func() {
		for ctx.Err() == nil {
			r, cancel := context.WithTimeout(ctx, 25*time.Second)
			links := s.cfg.scan(r)
			cancel()
			s.mu.Lock()
			s.current.Links = links
			s.current.Scanned = time.Now().UTC()
			s.mu.Unlock()
			select {
			case <-ctx.Done():
				return
			case <-time.After(45 * time.Second):
			}
		}
	}()
	for ctx.Err() == nil {
		r, cancel := context.WithTimeout(ctx, 5*time.Second)
		f, obs := s.cfg.observe(r)
		cancel()
		s.mu.Lock()
		f.Scanned = s.current.Scanned
		f.Links = append([]link{}, s.current.Links...)
		for i := range f.Links {
			a, b := s.cfg.Routes[i].A, s.cfg.Routes[i].B
			f.Links[i].Directions = [2]ibc.Direction{ibc.Compare(a, b, obs[a.Chain], obs[b.Chain], time.Now(), 250*time.Millisecond), ibc.Compare(b, a, obs[b.Chain], obs[a.Chain], time.Now(), 250*time.Millisecond)}
		}
		s.current = f
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-time.After(6 * time.Second):
		}
	}
}
func metrics(w http.ResponseWriter, f fleet) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	for _, n := range f.Nodes {
		up := 0
		if n.Problem == "" {
			up = 1
		}
		fmt.Fprintf(w, "streamer_ibc_reader_up{chain=%q} %d\nstreamer_ibc_height{chain=%q} %d\nstreamer_ibc_missing_blocks{chain=%q} %d\n", n.ID, up, n.ID, n.Height, n.ID, n.Gaps)
		if n.Mode == "ibc-only" || n.Mode == "proof-only" || n.Mode == "embedded" {
			fmt.Fprintf(w, "streamer_ibc_p2p_blocks_total{chain=%q} %d\nstreamer_ibc_proof_failures_total{chain=%q} %d\n", n.ID, n.P2P, n.ID, n.Failures)
		}
	}
	for _, l := range f.Links {
		ok := 0
		if l.Open && len(l.Issues) == 0 {
			ok = 1
		}
		fmt.Fprintf(w, "streamer_ibc_scan_ok{chain=%q,channel=%q} %d\n", l.Ends[0].Chain, l.Ends[0].Channel, ok)
		for _, d := range l.Directions {
			if d.Src.Chain == "" {
				continue
			}
			labels := fmt.Sprintf("chain=%q,channel=%q", d.Src.Chain, d.Src.Channel)
			if ok == 1 {
				count := 0
				for _, p := range l.Pending {
					if p.From == d.Src.Chain {
						count++
					}
				}
				fmt.Fprintf(w, "streamer_ibc_outstanding{%s} %d\n", labels, count)
			}
			if !d.Ready {
				continue
			}
			fmt.Fprintf(w, "streamer_ibc_window_sends{%s} %d\nstreamer_ibc_window_timeouts{%s} %d\n", labels, d.Sent, labels, d.Timeouts)
			if d.P95 != nil {
				fmt.Fprintf(w, "streamer_ibc_receive_p95_ms{%s} %d\n", labels, *d.P95)
			}
		}
	}
}
func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'; object-src 'none'")
	if r.Host != s.host {
		http.Error(w, "wrong host", 403)
		return
	}
	if r.Method == "GET" {
		switch r.URL.Path {
		case "/api/fleet":
			f := s.snapshot()
			s.ops.Lock()
			jobs := append([]job{}, s.jobs...)
			s.ops.Unlock()
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(struct {
				fleet
				Jobs    []job
				Enabled bool
			}{f, jobs, s.token != ""})
			return
		case "/favicon.ico":
			w.WriteHeader(http.StatusNoContent)
			return
		case "/metrics":
			metrics(w, s.snapshot())
			return
		case "/", "/app.js", "/style.css":
			name := r.URL.Path[1:]
			if name == "" {
				name = "index.html"
			}
			b, _ := assets.ReadFile(name)
			w.Header().Set("Content-Type", map[string]string{"index.html": "text/html; charset=utf-8", "app.js": "text/javascript; charset=utf-8", "style.css": "text/css; charset=utf-8"}[name])
			w.Write(b)
			return
		}
	}
	if r.Method != "POST" || r.URL.Path != "/api/request" {
		http.NotFound(w, r)
		return
	}
	if r.Header.Get("Origin") != "http://"+s.host || r.Header.Get("Content-Type") != "application/json" || r.Header.Get("X-Streamer") != "admin" {
		http.Error(w, "same origin required", 403)
		return
	}
	var q struct {
		Command, ID string
		Intent      intent
	}
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	d.DisallowUnknownFields()
	if d.Decode(&q) != nil || d.Decode(new(any)) != io.EOF {
		http.Error(w, "invalid request", 400)
		return
	}
	if q.Command != "draft" && q.Command != "cancel" && (s.token == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+s.token)) != 1) {
		http.Error(w, "operator authorization required", 403)
		return
	}
	j, e := s.change(r.Context(), q.Command, q.Intent, q.ID)
	if e != nil {
		http.Error(w, e.Error(), 409)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(j)
}
func local(addr string) bool {
	h, p, e := net.SplitHostPort(addr)
	return e == nil && net.ParseIP(h).IsLoopback() && p != ""
}
func validate(c config) error {
	bad := errors.New("invalid network, endpoint or signing policy")
	if len(c.Networks) < 2 || len(c.Networks) > 32 || len(c.Routes) > 32 {
		return bad
	}
	if c.Maintenance != "" {
		u, e := url.Parse(c.Maintenance)
		if e != nil || !local(u.Host) || u.Scheme != "http" || c.Maintenance != "http://"+u.Host {
			return bad
		}
	}
	ids := map[string]bool{}
	sockets := map[string]bool{}
	for _, n := range c.Networks {
		u, e := url.Parse(n.Feed)
		if e != nil || !local(u.Host) || u.Scheme != "http" || u.String() != "http://"+u.Host || n.Name == "" || ids[n.ID] || !regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9/._-]{1,90}$`).MatchString(n.Denom) {
			return bad
		}
		if _, e := ibc.NewUnpaired(n.ID); e != nil {
			return bad
		}
		if n.Mode != "observer" && n.Mode != "ibc-only" && n.Mode != "standby" && n.Mode != "proof-only" || n.Mode == "standby" && n.ID != ibc.Pledge2Chain || n.ID == ibc.Pledge2Chain && (!n.Testnet || n.Mode != "standby" && n.Mode != "ibc-only") {
			return bad
		}
		if n.REST != "" {
			v, e := url.Parse(n.REST)
			if e != nil || v.Host == "" || v.User != nil || v.RawQuery != "" || v.Fragment != "" || v.Scheme != "https" && !(v.Scheme == "http" && local(v.Host)) {
				return bad
			}
		}
		if n.Socket != "" {
			if !filepath.IsAbs(n.Socket) || filepath.Clean(n.Socket) != n.Socket || sockets[n.Socket] || n.MaxFee == 0 {
				return bad
			}
			sockets[n.Socket] = true
		} else if n.MaxFee != 0 {
			return bad
		}
		ids[n.ID] = true
	}
	if len(c.Routes) > 0 {
		if _, e := ibc.New(c.Routes[0].A.Chain, c.Routes); e != nil {
			return e
		}
	}
	for _, r := range c.Routes {
		if r.A.PortID() != "transfer" || r.B.PortID() != "transfer" || !ids[r.A.Chain] || !ids[r.B.Chain] || c.net(r.A.Chain).Testnet != c.net(r.B.Chain).Testnet {
			return bad
		}
	}
	for _, p := range c.Pairs {
		if !ids[p[0]] || !ids[p[1]] || p[0] == p[1] || c.net(p[0]).Testnet != c.net(p[1]).Testnet {
			return bad
		}
	}
	return nil
}
func start() error {
	cfg := flag.String("config", "", "JSON network profile")
	addr := flag.String("listen", "127.0.0.1:8890", "loopback host and port")
	journal := flag.String("journal", "", "private journal file")
	token := flag.String("operator-token-file", "", "enable execution requests with a private token file")
	flag.Parse()
	if *cfg == "" || *journal == "" || !local(*addr) {
		return errors.New("provide -config, -journal and a numeric loopback listener")
	}
	s := &server{host: *addr, path: *journal}
	f, e := os.Open(*cfg)
	if e != nil {
		return e
	}
	defer f.Close()
	d := json.NewDecoder(f)
	d.DisallowUnknownFields()
	if d.Decode(&s.cfg) != nil || d.Decode(new(any)) != io.EOF {
		return errors.New("invalid configuration")
	}
	if e = validate(s.cfg); e != nil {
		return e
	}
	lock, e := os.OpenFile(*journal+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if e != nil {
		return e
	}
	defer lock.Close()
	if e = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); e != nil {
		return e
	}
	raw, e := os.ReadFile(*journal)
	if e == nil {
		if e = json.Unmarshal(raw, &s.jobs); e != nil {
			return e
		}
	} else if !os.IsNotExist(e) {
		return e
	}
	if *token != "" {
		info, e := os.Stat(*token)
		if e != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
			return errors.New("private token file required")
		}
		t, e := os.ReadFile(*token)
		s.token = strings.TrimSpace(string(t))
		if e != nil || len(s.token) < 32 {
			return errors.New("invalid operator token")
		}
	}
	go s.monitor(context.Background())
	srv := http.Server{Addr: *addr, Handler: s, ReadHeaderTimeout: 4 * time.Second, ReadTimeout: 8 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16384}
	log.Printf("Streamer IBC console http://%s", *addr)
	return srv.ListenAndServe()
}
func main() {
	if e := start(); e != nil {
		log.Fatal(e)
	}
}
