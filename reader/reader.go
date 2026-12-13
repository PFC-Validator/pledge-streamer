// Package reader accepts validated CometBFT block/result pairs and optional
// local mempool admissions. The host owns consensus and application execution.
package reader

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/PFC-Validator/pledge-streamer/archive"
	"github.com/PFC-Validator/pledge-streamer/archivefeed"
	"github.com/PFC-Validator/pledge-streamer/gqlapi"
	"github.com/PFC-Validator/pledge-streamer/internal/comet"
	"github.com/PFC-Validator/pledge-streamer/signals"
)

// Config identifies one network generation. The checkpoint must be obtained
// independently from a trusted source. The first Commit must match it.
type Config struct {
	Lane       archive.Lane
	Manifest   string
	Local      signals.LocalRead
	Admissions bool
}
type entry struct {
	height int64
	data   archivefeed.Pair
}
type arrival struct {
	height int64
	at     time.Time
	tx     []byte
}
type Reader struct {
	cfg           Config
	feed          signals.Feed
	mu            sync.RWMutex
	head          archivefeed.Head
	hash          string
	at            time.Time
	recent        []entry
	size          int
	queue         chan arrival
	dropped, seen atomic.Uint64
	cancel        context.CancelFunc
	done          chan struct{}
}

var slug = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)

func New(ctx context.Context, c Config) (*Reader, error) {
	l := c.Lane
	hash, err := hex.DecodeString(l.AnchorHash)
	if !slug.MatchString(l.Slug) || l.ChainID == "" || len(l.ChainID) > 100 || l.Incarnation < 1 || l.AnchorHeight < 1 || err != nil || len(hash) != 32 || bytes.Equal(hash, make([]byte, 32)) {
		return nil, errors.New("invalid chain identity or checkpoint")
	}
	r := &Reader{cfg: c, done: make(chan struct{}), head: archivefeed.Head{Lane: l, LiveFrom: l.AnchorHeight}}
	run, cancel := context.WithCancel(ctx)
	r.cancel = cancel
	id := signals.Identity{Lane: l.Slug, Chain: l.ChainID, Incarnation: l.Incarnation}
	if err := r.feed.ConfigureHost(run, c.Manifest, id, c.Local, c.Admissions); err != nil {
		cancel()
		return nil, err
	}
	if c.Admissions {
		r.queue = make(chan arrival, 32)
		go r.drain(run)
	} else {
		close(r.done)
	}
	return r, nil
}

// Close waits for current generator calls. Stop upstream callbacks first.
func (r *Reader) Close() { r.cancel(); <-r.done; r.feed.Close() }

// Admit is a bounded CheckTx callback. Call it only after local acceptance.
// Slow consumers may miss tentative arrivals. Never use this path for replay.
func (r *Reader) Admit(height int64, tx []byte) {
	if r.queue == nil {
		return
	}
	if height < 1 || len(tx) == 0 || len(tx) > 1<<20 || len(r.queue) == cap(r.queue) {
		r.dropped.Add(1)
		return
	}
	select {
	case r.queue <- arrival{height, time.Now().UTC(), bytes.Clone(tx)}:
	default:
		r.dropped.Add(1)
	}
}
func (r *Reader) drain(ctx context.Context) {
	defer close(r.done)
	for {
		select {
		case <-ctx.Done():
			return
		case a := <-r.queue:
			seq := r.seen.Add(1)
			hash := sha256.Sum256(a.tx)
			r.feed.PublishArrival(a.height, int64(seq), a.at, fmt.Sprintf("%X", hash), a.tx, r.dropped.Load())
		}
	}
}

// Commit takes Comet JSON result objects (without JSON-RPC envelopes).
// Submit from one post-commit goroutine, outside the consensus callback.
// live=false stores a replayed pair without running live generators.
func (r *Reader) Commit(height int64, block, results json.RawMessage, live bool) error {
	if len(block)+len(results) > archivefeed.MaxPair-128 {
		return errors.New("oversized pair")
	}
	b, err := comet.DecodeBlock(r.cfg.Lane.ChainID, height, block, results)
	if err != nil {
		return err
	}
	return r.install(b, live, "local")
}

func (r *Reader) install(b comet.Block, live bool, source string) error {
	now := time.Now().UTC()
	r.mu.Lock()
	if r.head.Tip == b.Height && r.hash == b.Hash {
		r.mu.Unlock()
		return nil
	}
	if r.head.Tip == 0 {
		if b.Height != r.cfg.Lane.AnchorHeight || !strings.EqualFold(b.Hash, r.cfg.Lane.AnchorHash) {
			r.mu.Unlock()
			return errors.New("first block must match checkpoint")
		}
	} else if b.Height != r.head.Tip+1 || b.ParentHash != r.hash || b.Time.Before(r.at) {
		r.mu.Unlock()
		return fmt.Errorf("block discontinuity at %d", b.Height)
	}
	n := len(b.Raw) + len(b.Results)
	if n > archivefeed.MaxPair-128 {
		r.mu.Unlock()
		return errors.New("oversized pair")
	}
	for len(r.recent) > 0 && (len(r.recent) >= 128 || r.size+n > archivefeed.MaxPair) {
		old := r.recent[0].data
		r.size -= len(old.Block) + len(old.Results)
		r.recent[0] = entry{}
		r.recent = r.recent[1:]
	}
	r.recent = append(r.recent, entry{b.Height, archivefeed.Pair{Block: bytes.Clone(b.Raw), Results: bytes.Clone(b.Results)}})
	r.size += n
	r.head.Base, r.head.Tip, r.hash, r.at = r.recent[0].height, b.Height, b.Hash, b.Time
	r.mu.Unlock()
	if live && r.feed.Configured() {
		var raw [][]byte
		if r.feed.Wants("transactions") {
			raw = make([][]byte, len(b.Transactions))
			for i, t := range b.Transactions {
				raw[i] = t.Raw
			}
		}
		r.feed.PublishBlock(r.cfg.Lane.ChainID, b.Height, b.Hash, source, now, b.Results, b.Header, raw)
	}
	return nil
}

func (r *Reader) Head() archivefeed.Head {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.head
}

func (r *Reader) Handler() http.Handler {
	m := http.NewServeMux()
	l := r.cfg.Lane
	m.Handle("GET /{$}", gqlapi.StreamDirectory(l.Slug, l.Incarnation, r.feed.HasPrimary()))
	if r.feed.Configured() {
		r.feed.Register(m)
	} else {
		m.HandleFunc("GET /generators", func(w http.ResponseWriter, _ *http.Request) {
			reply(w, map[string]any{"schema": 1, "modules": []string{}})
		})
	}
	m.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		r.mu.RLock()
		age := time.Since(r.at)
		ready := r.head.Tip > 0 && age >= -5*time.Second && age < 1*time.Minute
		r.mu.RUnlock()
		if !ready {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		reply(w, map[string]bool{"ready": ready})
	})
	m.HandleFunc("GET /status.json", func(w http.ResponseWriter, _ *http.Request) {
		r.mu.RLock()
		h, hash, at := r.head, r.hash, r.at
		r.mu.RUnlock()
		reply(w, map[string]any{"lane": l.Slug, "chain_id": l.ChainID, "incarnation": l.Incarnation, "height": h.Tip, "block_hash": hash, "block_time": at, "base": h.Base, "mempool": r.cfg.Admissions, "local_queries": r.cfg.Local != nil})
	})
	m.HandleFunc("GET /v1/head", func(w http.ResponseWriter, _ *http.Request) {
		h := r.Head()
		if h.Tip == 0 {
			w.WriteHeader(503)
			return
		}
		reply(w, h)
	})
	m.HandleFunc("GET /v1/block/{height}", func(w http.ResponseWriter, q *http.Request) {
		n, err := strconv.ParseInt(q.PathValue("height"), 10, 64)
		if err != nil || n < 1 {
			w.WriteHeader(400)
			return
		}
		r.mu.RLock()
		if n < r.head.Base {
			r.mu.RUnlock()
			w.WriteHeader(410)
			return
		}
		if n > r.head.Tip {
			r.mu.RUnlock()
			w.WriteHeader(404)
			return
		}
		pair := r.recent[n-r.head.Base].data
		r.mu.RUnlock()
		reply(w, pair)
	})
	m.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		h := r.Head()
		fmt.Fprintf(w, "streamer_height %d\nstreamer_base_height %d\nstreamer_admissions_total %d\nstreamer_admission_drops_total %d\n", h.Tip, h.Base, r.seen.Load(), r.dropped.Load())
	})
	return m
}

func reply(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(v)
}
