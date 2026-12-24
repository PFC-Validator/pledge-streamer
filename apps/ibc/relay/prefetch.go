package relay

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	cjson "github.com/cometbft/cometbft/libs/json"
	rpc "github.com/cometbft/cometbft/rpc/client"
	core "github.com/cometbft/cometbft/rpc/core/types"
	channel "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	host "github.com/cosmos/ibc-go/v8/modules/core/24-host"
)

const pathRefreshInterval = 10

// pendingReads is speculative. No result or proof may enter recentReads
// until checked against the independently authenticated H+1 header.
type pendingReads struct {
	height  int64
	index   int
	results *core.ResultBlockResults
	hints   []channel.Packet
	queries map[string]*core.ResultABCIQuery
}

func (o *onlyReader) prefetch(ctx context.Context, idx int, h int64) {
	ctx, cancel := context.WithTimeout(ctx, 1400*time.Millisecond)
	defer cancel()
	n := o.sources[idx]
	b, e := n.BlockResults(ctx, &h)
	if e != nil || b == nil || b.Height != h {
		return
	}
	raw, e := cjson.Marshal(b)
	if e != nil || len(raw) > 2<<20 {
		return
	}
	obs, e := o.cfg.onlyObserver()
	if e != nil {
		return
	}
	obs.Observe(o.cfg.Chain, h, "rpc", time.Now(), raw)
	p := &pendingReads{height: h, index: idx, results: b}
	for _, ev := range obs.Snapshot().Events {
		if ev.Kind != ibc.Send {
			continue
		}
		if q, err := ExtractPacket(b, ev); err == nil {
			p.hints = append(p.hints, q)
		}
		if len(p.hints) >= 8 {
			break
		}
	}
	o.mu.Lock()
	if o.status.Height != h {
		o.mu.Unlock()
		return
	}
	o.pending = p
	var paths []string
	if o.status.ProofHeight > 0 && h-o.status.ProofHeight == pathRefreshInterval {
		paths = o.pathKeys
	}
	o.mu.Unlock()
	// Give packet proofs priority. A slow metadata refresh must not hold up a packet.
	keys := make([]string, 0, len(p.hints))
	for _, q := range p.hints {
		keys = append(keys, string(host.PacketCommitmentKey(q.SourcePort, q.SourceChannel, q.Sequence)))
	}
	for _, batch := range [][]string{keys, paths} {
		if len(batch) == 0 || ctx.Err() != nil {
			continue
		}
		ready := *p
		ready.queries = prefetchQueries(ctx, n, h, batch)
		maps.Copy(ready.queries, p.queries)
		o.mu.Lock()
		if o.pending != p || o.status.Height != h {
			o.mu.Unlock()
			return
		}
		o.pending = &ready
		p = &ready
		o.mu.Unlock()
	}
}

// At most two concurrent calls, all under the existing per-height deadline.
// A missing, stale or invalid proof falls back to the normal authenticated read.
func prefetchQueries(ctx context.Context, n Source, h int64, keys []string) map[string]*core.ResultABCIQuery {
	var mu sync.Mutex
	var wg sync.WaitGroup
	out := make(map[string]*core.ResultABCIQuery)
	for start := 0; start < min(2, len(keys)); start++ {
		wg.Go(func() {
			for i := start; i < len(keys) && ctx.Err() == nil; i += 2 {
				key := keys[i]
				v, err := n.ABCIQueryWithOptions(ctx, "/store/ibc/key", []byte(key), rpc.ABCIQueryOptions{Height: h, Prove: true})
				if err == nil && v != nil && v.Response.Size() <= 128<<10 {
					mu.Lock()
					out[key] = v
					mu.Unlock()
				}
			}
		})
	}
	wg.Wait()
	return out
}
func (o *onlyReader) prefetched(index int, height int64) *pendingReads {
	o.mu.RLock()
	defer o.mu.RUnlock()
	if p := o.pending; p != nil && p.index == index && p.height == height {
		return p
	}
	return nil
}

// Only the loopback sidecar can request hints. Never expose these over
// the verified observations endpoint or the authenticated peer RPC.
func (o *onlyReader) previews(w http.ResponseWriter, r *http.Request) {
	h, e := strconv.ParseInt(r.URL.Query().Get("height"), 10, 64)
	if e != nil || h <= 0 || r.Header.Get("Origin") != "" || "http://"+r.Host != o.cfg.RPC {
		http.Error(w, "bad request", 400)
		return
	}
	o.mu.RLock()
	p, cur := o.pending, o.status.Height
	o.mu.RUnlock()
	if p == nil || p.height != h || cur != h {
		w.WriteHeader(204)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(p.hints)
}

// A signed block timestamp can already be one block interval old when
// the RPC publishes its commit. Allow one observed interval plus three
// seconds of reader latency, bounded even after a prolonged chain halt.
// This gate only schedules speculative reads. The verified results and
// store proofs still require the next authenticated header.
func previewCurrent(prev, tip *checkedBlock, now time.Time) bool {
	if tip == nil || tip.header.Header == nil {
		return false
	}
	window := 6 * time.Second
	if prev != nil && prev.header.Header != nil {
		if tip.header.Height <= prev.header.Height {
			return false
		}
		if tip.header.Height == prev.header.Height+1 {
			spacing := tip.header.Time.Sub(prev.header.Time)
			window = min(12*time.Second, max(window, spacing+3*time.Second))
		}
	}
	return now.Sub(tip.header.Time) < window
}
