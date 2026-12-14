package signals

import (
	"bytes"
	"encoding/json"
	"net/http"
	"time"
)

type tip struct {
	height int64
	hash   string
}

// PublishBlock takes ordered raw transactions when requested. Transaction
// modules receive one batch per committed block, including failed results.
func (f *Feed) PublishBlock(chain string, height int64, hash, source string, at time.Time, results, header json.RawMessage, txs [][]byte) {
	f.ibc.Observe(chain, height, source, at, results)
	if f.plugins == nil {
		f.Publish(chain, height, hash, source, at, results)
		return
	}
	s := sample{height: height, hash: hash, source: source, at: at, results: results}
	if len(header) <= 256<<10 {
		s.header = bytes.Clone(header)
	}
	if f.Wants("transactions") {
		total := 0
		if len(txs) <= 100000 {
			s.txs = make([][]byte, len(txs))
			for i, tx := range txs {
				total += len(tx)
				if total > 6<<20 {
					s.txs = nil
					break
				}
				s.txs[i] = bytes.Clone(tx)
			}
		}
	}
	f.plugins.publish(chain, s)
}

func (f *Feed) Wants(stream string) bool {
	if f == nil || f.plugins == nil {
		return false
	}
	for _, g := range f.plugins.all {
		if g.Stream == stream {
			return true
		}
	}
	return false
}
func (f *Feed) Configured() bool { return f != nil && f.plugins != nil }

// PublishArrival runs on the asynchronous admission bus. It never invokes
// the VM here. A full module queue drops that admission and counts the gap.
func (f *Feed) PublishArrival(height, seq int64, at time.Time, txHash string, tx []byte, ingressDropped uint64) {
	if !f.Wants("mempool") || height < 1 || seq < 1 || len(tx) == 0 || len(tx) > 1<<20 {
		return
	}
	s := sample{height: height, source: "mempool", at: at, sequence: seq, txHash: txHash, tx: bytes.Clone(tx), ingressDropped: ingressDropped}
	if p := f.plugins.head.Load(); p != nil && p.height == height {
		s.hash = p.hash
	}
	for _, g := range f.plugins.all {
		if g.Stream != "mempool" {
			continue
		}
		select {
		case g.pending <- s:
		default:
			g.dropped.Add(1)
		}
	}
}

func (s *generators) directory(w http.ResponseWriter, _ *http.Request) {
	list := make([]any, 0, len(s.all))
	for _, g := range s.all {
		cursor := "height"
		if g.Stream == "mempool" {
			cursor = "sequence"
		}
		list = append(list, map[string]any{"name": g.Name, "version": g.Version, "stream": g.Stream, "code_sha256": g.SHA, "dropped": g.dropped.Load(), "cursor": cursor, "latest": "/generators/" + g.Name + "/signals/latest"})
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"schema": 1, "lane": s.Lane, "incarnation": s.Incarnation, "chain_id": s.Chain, "modules": list})
}
