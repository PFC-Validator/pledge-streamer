package relay

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	cjson "github.com/cometbft/cometbft/libs/json"
	rpc "github.com/cometbft/cometbft/rpc/client"
	core "github.com/cometbft/cometbft/rpc/core/types"
	channel "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	host "github.com/cosmos/ibc-go/v8/modules/core/24-host"
)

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
	o.mu.Unlock()
	if len(p.hints) == 0 {
		return
	}
	queries := map[string]*core.ResultABCIQuery{}
	for _, q := range p.hints {
		key := host.PacketCommitmentKey(q.SourcePort, q.SourceChannel, q.Sequence)
		v, err := n.ABCIQueryWithOptions(ctx, "/store/ibc/key", key, rpc.ABCIQueryOptions{Height: h, Prove: true})
		if err == nil && v != nil && v.Response.Size() <= 128<<10 {
			queries[string(key)] = v
		}
	}
	ready := *p
	ready.queries = queries
	o.mu.Lock()
	if o.pending == p {
		o.pending = &ready
	}
	o.mu.Unlock()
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
