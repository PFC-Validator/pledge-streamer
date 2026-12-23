// Package admission exports local Comet acceptance metadata, never transaction
// payloads. The hot path does not take a lock or interact with the network.
package admission

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"
)

type sample struct {
	when   time.Time
	hash   [32]byte
	seq    uint64
	height int64
}

type event struct {
	Source    string    `json:"source"`
	Session   string    `json:"session"`
	At        time.Time `json:"observed_at"`
	Sequence  uint64    `json:"sequence"`
	Dropped   uint64    `json:"ingress_dropped"`
	Height    int64     `json:"height"`
	Hash      string    `json:"hash,omitempty"`
	Tentative bool      `json:"tentative"`
	Heartbeat bool      `json:"heartbeat,omitempty"`
}

type Stream struct {
	source     string
	session    string
	seq        atomic.Uint64
	dropped    atomic.Uint64
	subscriber atomic.Pointer[chan sample]
}

// Accept copies an already computed digest. The buffer belongs to one
// subscriber, so stale frames are discarded on disconnect.
func (s *Stream) Accept(when time.Time, hash [32]byte, height int64) {
	v := sample{when, hash, s.seq.Add(1), height}
	if ch := s.subscriber.Load(); ch != nil {
		select {
		case *ch <- v:
			return
		default:
		}
	}
	s.dropped.Add(1)
}

func (s *Stream) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" || r.URL.Path != "/admissions" || r.URL.RawQuery != "" || r.Header.Get("Origin") != "" {
		http.NotFound(w, r)
		return
	}
	ch := make(chan sample, 256)
	if !s.subscriber.CompareAndSwap(nil, &ch) {
		http.Error(w, "already streaming", http.StatusConflict)
		return
	}
	defer s.subscriber.Store(nil)
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Cache-Control", "no-store")
	control := http.NewResponseController(w)
	enc := json.NewEncoder(w)
	write := func(v event) bool {
		v.Source = s.source
		v.Session = s.session
		v.Dropped = s.dropped.Load()
		return control.SetWriteDeadline(time.Now().Add(3*time.Second)) == nil && enc.Encode(v) == nil && control.Flush() == nil
	}
	beat := func() bool { return write(event{At: time.Now().UTC(), Heartbeat: true, Sequence: s.seq.Load()}) }
	if !beat() {
		return
	}
	ticks := time.NewTicker(10 * time.Second)
	defer ticks.Stop()
	for {
		select {
		case v := <-ch:
			if !write(event{At: v.when.UTC(), Sequence: v.seq, Height: v.height, Tentative: true, Hash: strings.ToUpper(hex.EncodeToString(v.hash[:]))}) {
				return
			}
		case <-ticks.C:
			if !beat() {
				return
			}
		case <-r.Context().Done():
			return
		}
	}
}

// Optional leaves core operation unchanged when no address is set or a
// listener cannot be opened. Bind to loopback unless ingress is controlled.
func Optional(source string) *Stream {
	addr := os.Getenv("THOR_ADMISSION_ADDR")
	if addr == "" {
		return nil
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		fmt.Fprintln(os.Stderr, "admission telemetry disabled:", err)
		return nil
	}
	var session [16]byte
	if _, err := rand.Read(session[:]); err != nil {
		ln.Close()
		return nil
	}
	s := &Stream{source: source, session: hex.EncodeToString(session[:])}
	srv := &http.Server{Handler: s, ReadHeaderTimeout: 2 * time.Second, IdleTimeout: 5 * time.Second, MaxHeaderBytes: 4096}
	go func() {
		if err := srv.Serve(ln); err != nil {
			fmt.Fprintln(os.Stderr, "admission telemetry stopped:", err)
		}
	}()
	return s
}
