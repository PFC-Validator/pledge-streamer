package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/native"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/light"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	cb "github.com/cometbft/cometbft/libs/bytes"
	cjson "github.com/cometbft/cometbft/libs/json"
	rpc "github.com/cometbft/cometbft/rpc/client"
	ct "github.com/cometbft/cometbft/rpc/core/types"
	cm "github.com/cometbft/cometbft/types"
	host "github.com/cosmos/ibc-go/v8/modules/core/24-host"
)

// Embedded uses the selected host's existing block store, state and mempool.
// The worker has no Comet endpoint, peers or independent consensus client.
type Embedded struct {
	profile native.Profile
	http    *http.Client
	obs     *ibc.Observer
	mu      sync.RWMutex
	status  onlyStatus
}

func NewEmbedded(routes []ibc.Route, dir string) (*Embedded, error) {
	return NewEmbeddedFor(ibc.Pledge2Chain, routes, dir)
}

func NewEmbeddedFor(chain string, routes []ibc.Route, dir string) (*Embedded, error) {
	obs, e := ibc.New(chain, routes)
	if e != nil {
		return nil, e
	}
	return newEmbedded(chain, dir, obs)
}

func newEmbedded(chain, dir string, obs *ibc.Observer) (*Embedded, error) {
	p, e := native.Pinned(chain)
	if e != nil {
		return nil, e
	}
	tls, e := native.TLS(dir, false)
	if e != nil {
		return nil, e
	}
	tls.ServerName = p.Server
	return &Embedded{profile: p, http: &http.Client{Transport: &http.Transport{TLSClientConfig: tls, IdleConnTimeout: time.Minute}, Timeout: 29 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, obs: obs}, nil
}

type request = native.Request

func callNative[T any](ctx context.Context, n *Embedded, op string, q request) (*T, error) {
	body, e := json.Marshal(q)
	if e != nil {
		return nil, e
	}
	r, e := http.NewRequestWithContext(ctx, "POST", "https://"+n.profile.Server+":"+native.Port+n.profile.Prefix+op, bytes.NewReader(body))
	if e != nil {
		return nil, e
	}
	r.Header.Set("Content-Type", "application/json")
	res, e := n.http.Do(r)
	if e != nil {
		return nil, e
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return nil, fmt.Errorf("embedded %s: %d", op, res.StatusCode)
	}
	data, e := io.ReadAll(io.LimitReader(res.Body, (16<<20)+1))
	var v T
	if e != nil || len(data) > 16<<20 || bytes.Equal(data, []byte("null")) || cjson.Unmarshal(data, &v) != nil {
		return nil, fmt.Errorf("invalid embedded %s result", op)
	}
	return &v, nil
}
func (n *Embedded) Commit(ctx context.Context, h *int64) (*ct.ResultCommit, error) {
	var q request
	if h != nil {
		q.Height = *h
	}
	return callNative[ct.ResultCommit](ctx, n, "header", q)
}
func (n *Embedded) Validators(ctx context.Context, h *int64, page, size *int) (*ct.ResultValidators, error) {
	if h == nil || page == nil || size == nil {
		return nil, errors.New("missing validator page")
	}
	return callNative[ct.ResultValidators](ctx, n, "validators", request{Height: *h, Page: *page, Size: *size})
}
func (n *Embedded) BlockResults(ctx context.Context, h *int64) (*ct.ResultBlockResults, error) {
	if h == nil {
		return nil, errors.New("missing block height")
	}
	return callNative[ct.ResultBlockResults](ctx, n, "results", request{Height: *h})
}
func (n *Embedded) Status(ctx context.Context) (*ct.ResultStatus, error) {
	return callNative[ct.ResultStatus](ctx, n, "sync", request{})
}
func (n *Embedded) ABCIQueryWithOptions(ctx context.Context, path string, key cb.HexBytes, o rpc.ABCIQueryOptions) (*ct.ResultABCIQuery, error) {
	return callNative[ct.ResultABCIQuery](ctx, n, "state", request{Height: o.Height, Path: path, Data: key, Prove: o.Prove})
}
func (n *Embedded) ABCIQuery(ctx context.Context, path string, key cb.HexBytes) (*ct.ResultABCIQuery, error) {
	return n.ABCIQueryWithOptions(ctx, path, key, rpc.ABCIQueryOptions{})
}
func (n *Embedded) BroadcastTxSync(ctx context.Context, t cm.Tx) (*ct.ResultBroadcastTx, error) {
	return callNative[ct.ResultBroadcastTx](ctx, n, "admit", request{Data: t})
}
func (n *Embedded) Receipt(ctx context.Context, hash []byte, timeout uint64) (*ct.ResultTx, error) {
	r, e := callNative[ct.ResultTx](ctx, n, "receipt", request{Data: hash, Height: int64(timeout)})
	if e != nil {
		return nil, e
	}
	if r.Height <= int64(timeout)-tx.ValidBlocks || r.Height > int64(timeout) || !bytes.Equal(r.Tx.Hash(), hash) {
		return nil, errors.New("invalid embedded receipt")
	}
	return r, nil
}

func (n *Embedded) Find(hint ibc.Event) (ibc.Event, error) {
	for _, v := range n.obs.Snapshot().Events {
		if v.Kind == hint.Kind && v.Sequence == hint.Sequence && v.Src == hint.Src && v.Dst == hint.Dst {
			return v, nil
		}
	}
	return hint, errors.New("packet outside retained embedded observations")
}

func (n *Embedded) state() onlyStatus { n.mu.RLock(); defer n.mu.RUnlock(); return n.status }
func (n *Embedded) Run(ctx context.Context, file string, notify func(ibc.Snapshot)) error {
	defer n.http.CloseIdleConnections()
	var last int64
	if b, e := os.ReadFile(file); e == nil {
		var s ibc.Snapshot
		if json.Unmarshal(b, &s) != nil || len(s.Blocks) == 0 {
			return errors.New("invalid embedded journal")
		}
		last = s.Blocks[len(s.Blocks)-1].Height
		if e = n.obs.Restore(s, last); e != nil {
			return e
		}
	} else if !os.IsNotExist(e) {
		return e
	}
	mux := http.NewServeMux()
	n.obs.Register(mux)
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(n.state())
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if time.Since(n.state().Time) > time.Minute {
			http.Error(w, "waiting for "+n.profile.Slug, 503)
			return
		}
		w.WriteHeader(204)
	})
	srv := http.Server{Addr: "127.0.0.1:" + n.profile.FeedPort, Handler: mux, ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 5 * time.Second}
	errs := make(chan error, 1)
	go func() { errs <- srv.ListenAndServe() }()
	defer srv.Close()
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-errs:
			return err
		default:
		}
		if err := n.step(ctx, &last, file, notify); err != nil {
			n.mu.Lock()
			n.status.Failures++
			n.mu.Unlock()
			log.Printf("%s native: %.220s", n.profile.Slug, err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(3 * time.Second):
			}
		}
	}
}

func (n *Embedded) step(ctx context.Context, last *int64, file string, notify func(ibc.Snapshot)) error {
	_, e := callNative[ct.ResultCommit](ctx, n, "head", request{Height: *last + 1})
	if e != nil {
		return e
	}
	height, seq, e := checkChain(ctx, n, n.profile.Chain, checkpoint{n.profile.Height, n.profile.Hash})
	if e != nil {
		return e
	}
	if height <= *last+1 || height <= n.profile.Height {
		return errors.New("waiting for newer native commit")
	}
	if *last == 0 {
		*last = max(n.profile.Height-1, height-33)
	}
	for *last < height-1 {
		h := *last + 1
		next := h + 1
		tip, e := n.Commit(ctx, &next)
		if e != nil {
			return e
		}
		if tip.Header == nil || tip.Commit == nil || tip.Height != next || tip.SignedHeader.ValidateBasic(n.profile.Chain) != nil {
			return errors.New("wrong embedded header")
		}
		res, e := n.BlockResults(ctx, &h)
		if e != nil {
			return e
		}
		if e = checkResults(res, tip.SignedHeader); e != nil {
			return e
		}
		raw, e := cjson.Marshal(res)
		if e != nil {
			return e
		}
		n.obs.Observe(n.profile.Chain, h, "local", tip.Time, raw)
		snap := n.obs.Snapshot()
		if len(snap.Blocks) == 0 || snap.Blocks[len(snap.Blocks)-1].Height != h {
			return errors.New("invalid embedded events")
		}
		if h == height-1 {
			data, e := json.Marshal(snap)
			if e != nil {
				return e
			}
			if e = os.WriteFile(file+".new", data, 0600); e != nil {
				return e
			}
			if e = os.Rename(file+".new", file); e != nil {
				return e
			}
			if time.Since(tip.Time) > time.Minute {
				return errors.New("catching up embedded events")
			}
			n.mu.Lock()
			n.status = onlyStatus{Chain: n.profile.Chain, Sequence: &seq, Provider: "embedded", Height: height, Hash: tip.Header.Hash().String(), Time: tip.Time, ProofHeight: h, P2PHeight: height, P2P: n.status.P2P + 1, Failures: n.status.Failures}
			n.mu.Unlock()
			notify(snap)
		}
		*last = h
	}
	return nil
}

// CheckEmbedded is an unsigned deployment gate. Check two distinct heads
// so a static but recent host cannot pass the native cutover.
func CheckEmbedded(ctx context.Context, dir string) error {
	return CheckEmbeddedFor(ctx, ibc.Pledge2Chain, dir)
}

func CheckEmbeddedFor(ctx context.Context, chain, dir string) error {
	n, e := newEmbedded(chain, dir, nil)
	if e != nil {
		return e
	}
	defer n.http.CloseIdleConnections()
	var last int64
	for i := 0; i < 2; i++ {
		if _, e := callNative[ct.ResultCommit](ctx, n, "head", request{Height: last}); e != nil {
			return e
		}
		height, seq, e := checkChain(ctx, n, n.profile.Chain, checkpoint{n.profile.Height, n.profile.Hash})
		if e != nil {
			return e
		}
		if height <= last {
			return errors.New("stalled embedded host")
		}
		st, e := n.Status(ctx)
		if e != nil {
			return e
		}
		if st.NodeInfo.Network != chain || st.SyncInfo.CatchingUp {
			return errors.New("host not synced")
		}
		tip, e := n.Commit(ctx, &height)
		if e != nil {
			return e
		}
		if tip.Header == nil || tip.Height != height {
			return errors.New("unexpected native header")
		}
		if _, e := light.Validators(ctx, n, height, tip.ValidatorsHash); e != nil {
			return e
		}
		h := height - 1
		res, e := n.BlockResults(ctx, &h)
		if e != nil {
			return e
		}
		if e = checkResults(res, tip.SignedHeader); e != nil {
			return e
		}
		log.Printf("verified embedded %s height=%d proof=%d next_channel_sequence=%d", n.profile.Slug, height, h, seq)
		last = height
	}
	return nil
}

// FindCommitted distinguishes a just-written commitment from lost history.
// A recovery hint comes from latest state, which can be ahead of the last
// result height covered by a signed header. Leave that packet pending.
func (n *Embedded) FindCommitted(ctx context.Context, hint ibc.Event) (ibc.Event, error) {
	height := n.state().ProofHeight
	ev, missing := n.Find(hint)
	if missing == nil || hint.Height != 0 || height < 1 {
		return ev, missing
	}
	seq, err := strconv.ParseUint(hint.Sequence, 10, 64)
	if err != nil || seq == 0 {
		return hint, missing
	}
	var key []byte
	switch hint.Kind {
	case ibc.Send:
		key = host.PacketCommitmentKey(hint.Src.PortID(), hint.Src.Channel, seq)
	case ibc.WriteAck:
		key = host.PacketAcknowledgementKey(hint.Dst.PortID(), hint.Dst.Channel, seq)
	default:
		return hint, missing
	}
	q, err := n.ABCIQueryWithOptions(ctx, "/store/ibc/key", key, rpc.ABCIQueryOptions{Height: height})
	if err != nil {
		return hint, err
	}
	if q.Response.Code != 0 || q.Response.Height != height || !bytes.Equal(q.Response.Key, key) {
		return hint, errors.New("invalid embedded recovery state")
	}
	if len(q.Response.Value) == 0 {
		return hint, ErrWait
	}
	return hint, missing
}
