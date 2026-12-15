// Package signals serves short, read-only per-block observations on the local
// reader. The durable source for replay is the archive or rolling block journal.
package signals

import (
	"encoding/json"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
)

const (
	capacity   = 128
	maxFrame   = 64 << 10
	maxResults = 8 << 20
)

type Frame struct {
	Lane           string          `json:"lane,omitempty"`
	Incarnation    int             `json:"incarnation,omitempty"`
	Stream         string          `json:"stream,omitempty"`
	Tentative      bool            `json:"tentative,omitempty"`
	Sequence       int64           `json:"sequence,omitempty"`
	TxHash         string          `json:"tx_hash,omitempty"`
	IngressDropped uint64          `json:"ingress_dropped,omitempty"`
	Generator      string          `json:"generator,omitempty"`
	Version        int             `json:"version,omitempty"`
	CodeSHA        string          `json:"code_sha256,omitempty"`
	InputSHA       string          `json:"input_sha256,omitempty"`
	Dropped        uint64          `json:"generator_dropped,omitempty"`
	Chain          string          `json:"chain_id"`
	Height         int64           `json:"height"`
	Hash           string          `json:"block_hash"`
	Source         string          `json:"source"`
	Received       time.Time       `json:"received_at"`
	Evaluated      time.Time       `json:"evaluated_at"`
	EvaluateMicros int64           `json:"evaluate_us"`
	Items          json.RawMessage `json:"signals"`
	Error          string          `json:"error,omitempty"`
}
type entry struct {
	height int64
	data   []byte
}

// Detector is trusted host code for one chain. An explicit Wasm manifest
// takes precedence over the host callback.
type Detector func(int64, json.RawMessage) ([]byte, error)

func NewFeed(chain string, detector Detector) *Feed {
	return &Feed{chain: chain, detector: detector}
}

type Feed struct {
	ibc      *ibc.Observer
	chain    string
	detector Detector
	plugins  *generators
	mu       sync.Mutex
	ring     [capacity]entry
	last     int64
	changed  chan struct{}
}

// Publish is called on a single writer after block validation. Readers retain
// immutable JSON. Slow clients cannot hold the writer's lock during network I/O.
func (f *Feed) Publish(chain string, height int64, hash, source string, received time.Time, results json.RawMessage) {
	if height <= 0 {
		return
	}
	if f.plugins != nil {
		f.plugins.publish(chain, sample{height: height, hash: hash, source: source, at: received, results: results})
		return
	}
	start := time.Now()
	x := Frame{Chain: chain, Height: height, Hash: hash, Source: source, Received: received.UTC()}
	switch {
	case f.detector == nil || chain != f.chain:
		x.Error = "not_configured"
	case len(results) > maxResults:
		x.Error = "results_too_large"
	default:
		data, err := f.detector(height, results)
		switch {
		case err != nil:
			x.Error = "invalid_sample"
		case len(data) > maxFrame:
			x.Error = "signals_too_large"
		case string(data) != "null":
			var items []json.RawMessage
			if json.Unmarshal(data, &items) != nil {
				x.Error = "invalid_sample"
			} else {
				x.Items = data
			}
		}
	}
	f.store(x, start)
}
func (f *Feed) store(x Frame, start time.Time) {
	height := x.Height
	if x.Tentative {
		height = x.Sequence
	}
	if len(x.Items) == 0 {
		x.Items = json.RawMessage("[]")
	}
	x.EvaluateMicros = time.Since(start).Microseconds()
	x.Evaluated = time.Now().UTC()
	data, err := json.Marshal(x)
	if err != nil || len(data) > maxFrame+1024 {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if height <= f.last {
		return
	}
	f.ring[height%capacity] = entry{height, data}
	f.last = height
	if f.changed != nil {
		close(f.changed)
		f.changed = nil
	}
}

func (f *Feed) read(h int64) ([]byte, <-chan struct{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if h == 0 {
		h = f.last
	}
	if h > f.last {
		if f.changed == nil {
			f.changed = make(chan struct{})
		}
		return nil, f.changed
	}
	v := f.ring[h%capacity]
	if v.height != h {
		return nil, nil
	}
	return v.data, nil
}

// EnableIBC runs at initialization, before the first publish.
func (f *Feed) EnableIBC(routes []ibc.Route) error {
	observer, err := ibc.New(f.chain, routes)
	if err != nil {
		return err
	}
	f.ibc = observer
	return nil
}
func (f *Feed) RegisterIBC(m *http.ServeMux) { f.ibc.Register(m) }

func (f *Feed) Register(m *http.ServeMux) {
	f.RegisterIBC(m)
	if f.plugins != nil {
		f.plugins.register(m)
		return
	}
	m.HandleFunc("GET /signals/latest", f.handle)
	m.HandleFunc("GET /signals/next", f.handle)
	m.HandleFunc("GET /signals/{height}", f.handle)
}
func (f *Feed) handle(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	var h int64
	next := r.URL.Path == "/signals/next"
	if r.URL.Path != "/signals/latest" {
		val := r.PathValue("height")
		if next {
			val = r.URL.Query().Get("after")
		}
		var err error
		h, err = strconv.ParseInt(val, 10, 64)
		if err != nil || h <= 0 || h == 1<<63-1 {
			w.WriteHeader(400)
			return
		}
		if next {
			h++
		}
	}
	data, wake := f.read(h)
	if next && wake != nil {
		select {
		case <-r.Context().Done():
			return
		case <-wake:
			data, wake = f.read(h)
		case <-time.After(3 * time.Second):
			w.WriteHeader(204)
			return
		}
	}
	switch {
	case len(data) > 0:
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(data)
	case h == 0:
		w.WriteHeader(503)
	case wake != nil && next:
		w.WriteHeader(204)
	case wake != nil:
		w.WriteHeader(404)
	default:
		w.WriteHeader(410)
	}
}
