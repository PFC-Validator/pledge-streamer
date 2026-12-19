package relay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/light"
	sdk "github.com/cosmos/cosmos-sdk/types"
	"strconv"
	"sync"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	cb "github.com/cometbft/cometbft/libs/bytes"
	rpc "github.com/cometbft/cometbft/rpc/client"
	core "github.com/cometbft/cometbft/rpc/core/types"
	auth "github.com/cosmos/cosmos-sdk/x/auth/types"
	host "github.com/cosmos/ibc-go/v8/modules/core/24-host"
	"golang.org/x/sync/singleflight"
)

// Per-attempt reads. An exact request joins any speculative read in progress.
// Prepare still checks every packet, channel, client, header and proof.
type raceReads struct {
	trace *raceTrace
	calls singleflight.Group
	cache sync.Map
}
type raceTrace struct {
	mu    sync.Mutex
	times map[string]int64
}

func (t *raceTrace) add(label string, start time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.times == nil {
		t.times = map[string]int64{}
	}
	t.times[label] += time.Since(start).Microseconds()
}
func (t *raceTrace) snapshot() map[string]int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	m := map[string]int64{}
	for k, v := range t.times {
		m[k] = v
	}
	return m
}
func timedRead[T any](r *raceReads, label, key string, read func() (*T, error)) (*T, error) {
	v, err, _ := r.calls.Do(key, func() (any, error) {
		if v, ok := r.cache.Load(key); ok {
			return v, nil
		}
		defer r.trace.add(label, time.Now())
		v, e := read()
		if e == nil && v != nil {
			r.cache.Store(key, v)
		}
		return v, e
	})
	if err != nil {
		return nil, err
	}
	if v == nil {
		return nil, errors.New("empty read")
	}
	return v.(*T), nil
}

type raceSource struct {
	Source
	raceReads
	name string
}

func (n *raceSource) Commit(ctx context.Context, h *int64) (*core.ResultCommit, error) {
	var key int64
	if h != nil {
		key = *h
	}
	return timedRead(&n.raceReads, n.name+"_header", fmt.Sprint("header", key), func() (*core.ResultCommit, error) {
		r, e := n.Source.Commit(ctx, h)
		if e == nil && h == nil && r != nil && r.Header != nil {
			n.cache.Store(fmt.Sprint("header", r.Height), r)
		}
		return r, e
	})
}
func (n *raceSource) BlockResults(ctx context.Context, h *int64) (*core.ResultBlockResults, error) {
	return timedRead(&n.raceReads, "packet_results", fmt.Sprint("results", *h), func() (*core.ResultBlockResults, error) { return n.Source.BlockResults(ctx, h) })
}
func (n *raceSource) Validators(ctx context.Context, h *int64, p, l *int) (*core.ResultValidators, error) {
	defer n.trace.add("validators", time.Now())
	return n.Source.Validators(ctx, h, p, l)
}
func (n *raceSource) ABCIQueryWithOptions(ctx context.Context, path string, k cb.HexBytes, o rpc.ABCIQueryOptions) (*core.ResultABCIQuery, error) {
	stage := n.name + "_metadata"
	if o.Prove {
		stage = "packet_proof"
	} else if len(k) >= 8 && string(k[:8]) == "clients/" {
		stage = "client_state"
	}
	return timedRead(&n.raceReads, stage, fmt.Sprintf("%s:%d:%t:%x", path, o.Height, o.Prove, []byte(k)), func() (*core.ResultABCIQuery, error) {
		// Comet can publish the target header before the application can
		// serve that height. Never cache a speculative failed store read.
		// Keep the requested height fixed. Leave proof and source reads alone.
		for attempt := 0; ; attempt++ {
			r, err := n.Source.ABCIQueryWithOptions(ctx, path, k, o)
			if err != nil || n.name != "target" || path != "/store/ibc/key" || o.Height <= 0 || o.Prove {
				return r, err
			}
			if r == nil {
				return nil, errors.New("empty target store response")
			}
			// Some SDK stores signal an unavailable version through Log
			// or an omitted key even with Code zero and the requested height.
			// Reject a different nonempty key immediately and never cache it.
			if len(r.Response.Key) > 0 && !bytes.Equal(r.Response.Key, k) {
				return nil, errors.New("IBC store key or height mismatch: unexpected target key")
			}
			if r.Response.Code == 0 && r.Response.Height == o.Height && r.Response.Log == "" && len(r.Response.Key) > 0 {
				return r, nil
			}
			if attempt == 3 {
				return nil, fmt.Errorf("target IBC store query failed at height %d (response height %d, code %d, missing key %t, log present %t)", o.Height, r.Response.Height, r.Response.Code, len(r.Response.Key) == 0, r.Response.Log != "")
			}
			start := time.Now()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After((25 * time.Millisecond) << attempt):
				n.trace.add("target_store_retry", start)
			}
		}
	})
}

type raceExecution struct {
	tx.RPC
	raceReads
}

func (e *raceExecution) Status(ctx context.Context) (*core.ResultStatus, error) {
	return timedRead(&e.raceReads, "execution_status", "status", func() (*core.ResultStatus, error) { return e.RPC.Status(ctx) })
}

const raceAccount = "/cosmos.auth.v1beta1.Query/AccountInfo"

func (e *raceExecution) ABCIQueryWithOptions(ctx context.Context, path string, k cb.HexBytes, o rpc.ABCIQueryOptions) (*core.ResultABCIQuery, error) {
	if path != raceAccount {
		defer e.trace.add("simulation", time.Now())
		return e.RPC.ABCIQueryWithOptions(ctx, path, k, o)
	}
	return timedRead(&e.raceReads, "account", string(k), func() (*core.ResultABCIQuery, error) { return e.RPC.ABCIQueryWithOptions(ctx, path, k, o) })
}

func (w *worker) sprint(ctx context.Context, r ibc.Route, j Job, row *RaceRow) error {
	return w.measure(ctx, r, j, row, tx.Probe)
}

type probeFunc func(context.Context, tx.RPC, tx.Config, []sdk.Msg, uint64) (tx.Result, error)

func (w *worker) measure(ctx context.Context, r ibc.Route, j Job, row *RaceRow, probe probeFunc) error {
	tr := &raceTrace{}
	start := time.Now()
	defer func() {
		row.StagesUS = tr.snapshot()
		row.TotalMS = time.Since(start).Milliseconds()
		row.FinishedMS = time.Now().UnixMilli()
	}()
	ctx, cancel := context.WithTimeout(w.validators.Context(ctx), 22*time.Second)
	defer cancel()
	peer := &raceSource{w.peers[r.B.Chain], raceReads{trace: tr}, "source"}
	local := &raceSource{w.target, raceReads{trace: tr}, "target"}
	seq, err := strconv.ParseUint(j.Hint.Sequence, 10, 64)
	if err != nil || seq == 0 {
		return errors.New("invalid sequence")
	}
	// Read the packet while waiting for the committing header. IBC-only feeds
	// already publish H after verifying H+1.
	go peer.BlockResults(ctx, &j.Hint.Height)
	warmTarget := func(local *raceSource) {
		if h, _, e := head(ctx, local, r.A.Chain); e == nil {
			height := int64(h.RevisionHeight)
			go func() {
				if c, e := checkPath(ctx, local, r.A, r.B, height); e == nil {
					light.PrefetchClient(ctx, local, height, c.ClientId)
				}
			}()
			k := host.PacketReceiptKey("transfer", r.A.Channel, seq)
			if j.Kind == "ack" {
				k = host.PacketCommitmentKey("transfer", r.A.Channel, seq)
			}
			_, _ = read(ctx, local, k, height)
		}
	}
	go warmTarget(local)
	var height int64
	for {
		h, _, e := head(ctx, peer, r.B.Chain)
		if e != nil {
			return e
		}
		height = int64(h.RevisionHeight)
		if height > j.Hint.Height {
			break
		}
		peer.cache.Delete("header0")
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	row.ProofHeight = height
	row.ProofMS = time.Now().UnixMilli()
	tr.add("wait_for_header", start)
	// Never reuse a target head from before a block wait.
	if time.Since(start) > time.Second {
		local = &raceSource{w.target, raceReads{trace: tr}, "target"}
		go warmTarget(local)
	}
	exec := &raceExecution{w.execution, raceReads{trace: tr}}
	if !w.cfg.Race.VerifyOnly {
		go exec.Status(ctx)
		query, _ := (&auth.QueryAccountInfoRequest{Address: w.signer}).Marshal()
		go exec.ABCIQueryWithOptions(ctx, raceAccount, query, rpc.ABCIQueryOptions{})
	}
	go checkPath(ctx, peer, r.B, r.A, height-1)
	k := host.PacketCommitmentKey("transfer", r.B.Channel, seq)
	if j.Kind == "ack" {
		k = host.PacketAcknowledgementKey("transfer", r.B.Channel, seq)
	}
	go peer.ABCIQueryWithOptions(ctx, "/store/ibc/key", k, rpc.ABCIQueryOptions{Height: height - 1, Prove: true})
	prep := time.Now()
	msgs, e := Prepare(ctx, local, peer, r.A, r.B, j, w.signer)
	tr.add("prepare_after_header", prep)
	if e != nil {
		return e
	}
	row.Updates = len(msgs) - 1
	if w.cfg.Race.VerifyOnly {
		return nil
	}
	result, e := probe(ctx, exec, *w.cfg.Tx, msgs, w.cfg.Race.Gas)
	row.Fee = result.Fee
	row.GasUsed = result.GasUsed
	if e == nil {
		row.ReadyMS = time.Now().UnixMilli()
	}
	return e
}
