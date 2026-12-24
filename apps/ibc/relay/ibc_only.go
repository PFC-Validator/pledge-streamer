package relay

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	verify "github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/light"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/proof"
	cbytes "github.com/cometbft/cometbft/libs/bytes"
	cjson "github.com/cometbft/cometbft/libs/json"
	cmlight "github.com/cometbft/cometbft/light"
	rpc "github.com/cometbft/cometbft/rpc/client"
	cmhttp "github.com/cometbft/cometbft/rpc/client/http"
	core "github.com/cometbft/cometbft/rpc/core/types"
	cm "github.com/cometbft/cometbft/types"
	client "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	commitment "github.com/cosmos/ibc-go/v8/modules/core/23-commitment/types"
	"golang.org/x/sync/errgroup"
)

// IBCOnly is a verified, read-only Source for a relay. There is no ABCI
// application or signing key here. Genesis and validator state stay remote.
type IBCOnly struct {
	Fast         bool     `json:"fast_prefetch,omitempty"`
	ProofOnly    bool     `json:"proof_only,omitempty"`
	AwaitChannel bool     `json:"await_channel,omitempty"`
	Providers    []string `json:"providers"`
	BlockPeers   []string `json:"block_peers"`
	Height       int64    `json:"trusted_height"`
	Hash         string   `json:"trusted_hash"`
	Period       int64    `json:"trust_seconds"`
	File         string   `json:"checkpoint"`
}

func (c Config) onlyObserver() (*ibc.Observer, error) {
	if c.IBCOnly.AwaitChannel {
		if len(c.Routes) != 0 {
			return nil, errors.New("await_channel requires zero routes")
		}
		return ibc.NewUnpaired(c.Chain)
	}
	return ibc.New(c.Chain, c.Routes)
}

func (c Config) validateOnly(live bool) error { return c.validateReader(live, false) }
func (c Config) validateReader(live, paired bool) error {
	o := c.IBCOnly
	if c.Mesh != (Mesh{}) && c.Mesh.Listen == "" {
		return errors.New("mesh listener required")
	}
	if live || c.Tx != nil || c.Standby || c.Profile != "" || c.Journal != "" || c.MaxAttempts != 0 || (!paired && c.Chain == ibc.Pledge2Chain) || len(c.Peers) != 0 || c.Feed != "" || !validEndpoint(c.RPC, true) {
		return errors.New("IBC-only requires a dedicated loopback reader, no signing or broadcasting")
	}
	if _, err := c.onlyObserver(); err != nil {
		return err
	}
	for _, r := range c.Routes {
		if r.A.Chain != c.Chain && r.B.Chain != c.Chain {
			return errors.New("unrelated route")
		}
	}
	b, err := hex.DecodeString(o.Hash)
	if err != nil || len(b) != 32 || o.Height < 3 || o.Period < 120 || o.Period > 30*86400 || !filepath.IsAbs(o.File) || len(o.Providers) == 0 || len(o.Providers) > 8 || len(o.BlockPeers) > 8 {
		return errors.New("invalid IBC-only anchor, checkpoint, or provider count")
	}
	for _, addr := range o.Providers {
		u, e := url.Parse(addr)
		if e != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return errors.New("expected HTTPS RPC provider")
		}
	}
	for _, addr := range o.BlockPeers {
		if err := validatePeer(addr); err != nil {
			return err
		}
	}
	return nil
}

type onlyStatus struct {
	ProofOnly   bool      `json:"proof_only,omitempty"`
	Sequence    *uint64   `json:"next_channel_sequence,omitempty"`
	Chain       string    `json:"chain_id"`
	Height      int64     `json:"verified_height"`
	Hash        string    `json:"block_hash"`
	Time        time.Time `json:"block_time"`
	Provider    string    `json:"provider"`
	P2P         int64     `json:"p2p_blocks"`
	P2PHeight   int64     `json:"p2p_height"`
	P2PTxs      int64     `json:"p2p_transactions"`
	Peer        string    `json:"last_peer"`
	Fallback    int64     `json:"rpc_fallback_blocks"`
	Failures    int64     `json:"failed_checks"`
	Paths       int       `json:"verified_paths"`
	ProofHeight int64     `json:"verified_store_height"`
	Packets     int64     `json:"verified_packets"`
	Unproven    int64     `json:"unproven_hints"`
	Broadcast   bool      `json:"broadcast"`
}
type resultAnchor struct {
	Height int64
	Hash   cbytes.HexBytes
}
type checkpointOnly struct {
	Results   []resultAnchor `json:"results,omitempty"`
	ProofOnly bool           `json:"proof_only,omitempty"`
	Chain     string
	Pin       string
	Header    cm.SignedHeader
	Snapshot  ibc.Snapshot
}
type checkedBlock struct {
	header     cm.SignedHeader
	validators *cm.ValidatorSet
}
type onlyReader struct {
	pathKeys  []string // immutable store key names from the last successful route check
	pending   *pendingReads
	published ibc.Snapshot
	recent    map[int64]*recentReads
	cfg       Config
	sources   []Source
	observer  *ibc.Observer
	onCommit  func(ibc.Snapshot)
	// Only the sync loop mutates the trust chain. Published headers are immutable.
	last    *checkedBlock
	mu      sync.RWMutex
	status  onlyStatus
	active  int
	history map[int64]*checkedBlock
	anchors map[int64]cbytes.HexBytes
}

func (o *onlyReader) ready() bool {
	s := o.state()
	return (!o.cfg.IBCOnly.AwaitChannel || s.Sequence != nil) && s.Height > 0 && s.Paths == len(o.cfg.Routes) && s.ProofHeight > 0 && s.Height-s.ProofHeight <= 10 && time.Since(s.Time) < time.Minute && time.Until(s.Time) < 10*time.Second
}
func (o *onlyReader) state() onlyStatus { o.mu.RLock(); defer o.mu.RUnlock(); return o.status }
func (o *onlyReader) snapshot(context.Context) (ibc.Snapshot, error) {
	if o.cfg.IBCOnly.ProofOnly || !o.ready() {
		return ibc.Snapshot{}, errors.New("verified source not ready")
	}
	o.mu.RLock()
	defer o.mu.RUnlock()
	snap := o.published
	snap.Blocks = append([]ibc.Clock{}, snap.Blocks...)
	snap.Events = append([]ibc.Event{}, snap.Events...)
	return snap, nil
}

func (o *onlyReader) discovery(w http.ResponseWriter, r *http.Request) {
	var after int64
	if q := r.URL.Query().Get("after"); q != "" {
		v, err := strconv.ParseInt(q, 10, 64)
		if err != nil || v < 0 {
			http.Error(w, "invalid height", 400)
			return
		}
		after = v
	}
	d := o.observer.Discovery(after)
	// Results at H are checked with the header at H+1. An observer may be
	// ahead while the sync loop writes its checkpoint. Never publish that tip.
	if !o.ready() || o.cfg.IBCOnly.ProofOnly || d.Height != o.state().Height-1 {
		http.Error(w, "verified source not ready", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(d)
}

func (o *onlyReader) restore() error {
	cfg := o.cfg.IBCOnly
	raw, e := os.ReadFile(cfg.File)
	if os.IsNotExist(e) {
		return nil
	}
	if e != nil {
		return e
	}
	var x checkpointOnly
	if cjson.Unmarshal(raw, &x) != nil || x.ProofOnly != cfg.ProofOnly || x.Chain != o.cfg.Chain || x.Pin != cfg.Hash || x.Header.Header == nil || x.Header.Commit == nil || x.Header.ValidateBasic(x.Chain) != nil || x.Header.Height < cfg.Height || x.Header.Height == cfg.Height && !strings.EqualFold(x.Header.Header.Hash().String(), cfg.Hash) {
		return errors.New("invalid IBC-only checkpoint")
	}
	if !cfg.ProofOnly {
		if e = o.observer.Restore(x.Snapshot, x.Header.Height-1); e != nil {
			return e
		}
	}
	if len(x.Results) > ibc.MaxEvents {
		return errors.New("too many result anchors")
	}
	o.anchors = make(map[int64]cbytes.HexBytes)
	for _, a := range x.Results {
		if a.Height < 1 || a.Height >= x.Header.Height || len(a.Hash) != 32 || o.anchors[a.Height] != nil {
			return errors.New("invalid result anchor")
		}
		o.anchors[a.Height] = a.Hash
	}
	o.history[x.Header.Height] = &checkedBlock{header: x.Header}
	o.last = &checkedBlock{header: x.Header}
	return nil
}
func (o *onlyReader) save(h cm.SignedHeader) error {
	cfg := o.cfg.IBCOnly
	// Retain the verified H+1 results root for each observed packet height.
	// Full headers and validator sets stay in the live ring only.
	x := checkpointOnly{ProofOnly: cfg.ProofOnly, Chain: o.cfg.Chain, Pin: cfg.Hash, Header: h, Snapshot: o.observer.Snapshot()}
	seen := make(map[int64]bool)
	for _, ev := range x.Snapshot.Events {
		if seen[ev.Height] {
			continue
		}
		seen[ev.Height] = true
		hash := o.anchors[ev.Height]
		if ev.Height == h.Height-1 {
			hash = h.LastResultsHash
		} else if b := o.history[ev.Height+1]; b != nil {
			hash = b.header.LastResultsHash
		}
		if len(hash) == 32 {
			x.Results = append(x.Results, resultAnchor{ev.Height, hash})
		}
	}
	b, e := cjson.Marshal(x)
	if e != nil {
		return e
	}
	f, e := os.CreateTemp(filepath.Dir(cfg.File), ".ibc-")
	if e != nil {
		return e
	}
	defer os.Remove(f.Name())
	_, e = f.Write(b)
	if e = errors.Join(e, f.Sync(), f.Close()); e != nil {
		return e
	}
	return os.Rename(f.Name(), cfg.File)
}

var errAwaitCommit = errors.New("awaiting next commit")

func (o *onlyReader) checked(ctx context.Context, n Source, h *int64, prev *checkedBlock, now time.Time) (*checkedBlock, error) {
	// At the live edge, an announced block may precede RPC publication.
	// A matching, still fresh tip is normal. Do not charge the fallback
	// endpoint for a block which has not been published yet.
	request := h
	if prev != nil && h != nil && *h == prev.header.Height+1 && now.Sub(prev.header.Time) < 25*time.Second {
		request = nil
	}
	r, e := n.Commit(ctx, request)
	if e == nil && request == nil && h != nil && r != nil && r.Header != nil && r.Commit != nil {
		if r.Height == prev.header.Height && r.SignedHeader.ValidateBasic(o.cfg.Chain) == nil && bytes.Equal(r.Header.Hash(), prev.header.Header.Hash()) {
			return nil, errAwaitCommit
		}
		if r.Height > *h {
			r, e = n.Commit(ctx, h)
		}
	}
	if e != nil {
		return nil, e
	}
	if r == nil || r.Header == nil || r.Commit == nil || r.SignedHeader.ValidateBasic(o.cfg.Chain) != nil || len(r.AppHash) != 32 || r.Time.After(now.Add(10*time.Second)) || h != nil && r.Height != *h {
		return nil, errors.New("invalid signed header")
	}
	conf := o.cfg.IBCOnly
	period := time.Duration(conf.Period) * time.Second
	if now.Sub(r.Time) >= period {
		return nil, errors.New("header outside trust period")
	}
	if prev == nil && (r.Height != conf.Height || !strings.EqualFold(r.Header.Hash().String(), conf.Hash)) {
		return nil, errors.New("checkpoint hash mismatch")
	}
	var vals *cm.ValidatorSet
	if prev != nil && prev.validators != nil && bytes.Equal(prev.header.ValidatorsHash, r.ValidatorsHash) {
		vals = prev.validators
	} else {
		vals, e = verify.Validators(ctx, n, r.Height, r.ValidatorsHash)
		if e != nil {
			return nil, e
		}
	}
	if prev == nil {
		e = vals.VerifyCommitLight(o.cfg.Chain, r.Commit.BlockID, r.Height, r.Commit)
	} else {
		if r.Height <= prev.header.Height {
			return nil, errors.New("non-increasing height")
		}
		if r.Height == prev.header.Height+1 && !r.LastBlockID.Equals(prev.header.Commit.BlockID) {
			return nil, errors.New("parent mismatch")
		}
		if prev.validators == nil && r.Height != prev.header.Height+1 {
			prev.validators, e = verify.Validators(ctx, n, prev.header.Height, prev.header.ValidatorsHash)
			if e != nil {
				return nil, e
			}
		}
		e = cmlight.Verify(&prev.header, prev.validators, &r.SignedHeader, vals, period, now, 10*time.Second, cmlight.DefaultTrustLevel)
	}
	if e != nil {
		return nil, e
	}
	return &checkedBlock{r.SignedHeader, vals}, nil
}

// Always request the actual proof, including for channel and connection
// metadata that a full node would normally read from its own store.
type checkedStore struct {
	recent *recentReads
	source Source
	header cm.SignedHeader
}

func (s checkedStore) verified(ctx context.Context, path string, key cbytes.HexBytes, opts rpc.ABCIQueryOptions) (*core.ResultABCIQuery, error) {
	if path != "/store/ibc/key" || len(key) == 0 || opts.Height != s.header.Height-1 || opts.Height < 2 {
		return nil, errors.New("unverified query height or path")
	}
	opts.Prove = true
	if s.recent != nil && s.recent.pending != nil {
		if v := s.recent.pending.queries[string(key)]; v != nil {
			if hit, err := s.checkResponse(key, opts, v); err == nil {
				return hit, nil
			}
		}
	}
	v, e := s.source.ABCIQueryWithOptions(ctx, path, key, opts)
	if e != nil {
		return nil, e
	}
	return s.checkResponse(key, opts, v)
}
func (s checkedStore) checkResponse(key cbytes.HexBytes, opts rpc.ABCIQueryOptions, v *core.ResultABCIQuery) (*core.ResultABCIQuery, error) {
	if v == nil || v.Response.Code != 0 || v.Response.Height != opts.Height || !bytes.Equal(key, v.Response.Key) || v.Response.ProofOps == nil {
		return nil, errors.New("wrong IBC proof response")
	}
	p, e := commitment.ConvertProofs(v.Response.ProofOps)
	if e != nil {
		return nil, e
	}
	root := commitment.NewMerkleRoot(s.header.AppHash)
	route := commitment.NewMerklePath("ibc", string(key))
	if len(v.Response.Value) > 0 {
		e = p.VerifyMembership(commitment.GetSDKSpecs(), root, route, v.Response.Value)
	} else {
		e = p.VerifyNonMembership(commitment.GetSDKSpecs(), root, route)
	}
	if e != nil {
		return nil, e
	}
	return v, nil
}

// ABCI events are hints. Only the deterministic result fields are hashed.
// Reconstruct packet bytes and require membership before counting a proof.
func (o *onlyReader) packetProofs(ctx context.Context, s checkedStore, res *core.ResultBlockResults) (int64, int64) {
	var ok, bad int64
	events := o.observer.Snapshot().Events
	for i := len(events) - 1; i >= 0 && events[i].Height == res.Height; i-- {
		event := events[i]
		kind := "recv"
		switch event.Kind {
		case ibc.Send:
		case ibc.WriteAck:
			kind = "ack"
		default:
			continue
		}
		if ok+bad >= 16 {
			bad++
			continue
		}
		p, ack, e := extract(res, event)
		if e == nil {
			h := client.NewHeight(client.ParseChainID(o.cfg.Chain), uint64(s.header.Height))
			_, e = proof.BuildForRoute(ctx, s, kind, p, ack, h, s.header.AppHash, "verify-only", event.Src, event.Dst)
		}
		if e != nil {
			bad++
		} else {
			ok++
		}
	}
	return ok, bad
}

func (o *onlyReader) step(ctx context.Context, index int, block blockHint) error {
	n := o.sources[index]
	now := time.Now()
	prev := o.last
	if prev == nil {
		anchor, err := o.checked(ctx, n, &o.cfg.IBCOnly.Height, nil, now)
		if err != nil {
			return fmt.Errorf("anchor: %w", err)
		}
		prev = anchor
	}
	var target *int64
	next := prev.header.Height + 1
	if block.block != nil {
		if block.block.Height < next {
			return nil
		}
		target = &block.block.Height
	}
	// Packet observers must read every height, including after restarts.
	// A proof-only reader has no event cursor and may verify a newer header directly.
	if o.last != nil && !o.cfg.IBCOnly.ProofOnly {
		target = &next
	}
	tip, e := o.checked(ctx, n, target, prev, now)
	if e != nil {
		return fmt.Errorf("commit: %w", e)
	}
	matched := block.block != nil && block.block.Height == tip.header.Height
	if matched && !bytes.Equal(block.block.Hash(), tip.header.Header.Hash()) {
		return errors.New("P2P block differs from verified header")
	}
	cache := &recentReads{}
	s := checkedStore{cache, n, tip.header}
	h := tip.header.Height - 1
	status := o.state()
	var nextKeys []string
	if o.cfg.IBCOnly.Fast && !o.cfg.IBCOnly.ProofOnly {
		// The only consumer of these speculative values is checkedStore.verified.
		cache.pending = o.prefetched(index, h)
	}
	if status.Provider != o.cfg.IBCOnly.Providers[index] || status.ProofHeight == 0 || h-status.ProofHeight >= pathRefreshInterval {
		started := time.Now()
		if o.cfg.IBCOnly.AwaitChannel {
			sequence, e := verifiedSequence(ctx, s)
			if e != nil {
				return fmt.Errorf("IBC channel counter: %w", e)
			}
			status.Sequence = &sequence
		}
		for _, r := range o.cfg.Routes {
			if r.B.Chain == o.cfg.Chain {
				r.A, r.B = r.B, r.A
			}
			if e := verifyPath(ctx, s, r.A, r.B, h); e != nil {
				return fmt.Errorf("%s: %w", r.A.Channel, e)
			}
		}
		status.ProofHeight = h
		status.Paths = len(o.cfg.Routes)
		if o.cfg.IBCOnly.Fast && !o.cfg.IBCOnly.ProofOnly {
			nextKeys = make([]string, 0, len(cache.queries))
			for k := range cache.queries {
				if len(nextKeys) >= 24 {
					break
				}
				nextKeys = append(nextKeys, k)
			}
			slog.Info("verified IBC paths", "chain", o.cfg.Chain, "store_height", h, "elapsed_ms", time.Since(started).Milliseconds(), "paths", status.Paths)
		}
	}
	var ok, bad int64
	status.ProofOnly = o.cfg.IBCOnly.ProofOnly
	if !status.ProofOnly {
		var res *core.ResultBlockResults
		if p := o.prefetched(index, h); p != nil && checkResults(p.results, tip.header) == nil {
			res = p.results
			cache.pending = p
		}
		if res == nil {
			res, e = resultRead(ctx, n, h)
		}
		if e != nil {
			return fmt.Errorf("results: %w", e)
		}
		if e = checkResults(res, tip.header); e != nil {
			return e
		}
		raw, e := cjson.Marshal(res)
		if e != nil {
			return e
		}
		if len(raw) <= 2<<20 {
			cache.results = res
		}
		o.observer.Observe(o.cfg.Chain, h, "rpc", tip.header.Time, raw)
		snap := o.observer.Snapshot()
		if len(snap.Blocks) == 0 || snap.Blocks[len(snap.Blocks)-1].Height != h {
			return errors.New("invalid result feed")
		}
		ok, bad = o.packetProofs(ctx, s, res)
	}
	if e = o.save(tip.header); e != nil {
		return fmt.Errorf("checkpoint: %w", e)
	}
	status.Height = tip.header.Height
	status.Hash = tip.header.Header.Hash().String()
	status.Time = tip.header.Time
	status.Provider = o.cfg.IBCOnly.Providers[index]
	if matched {
		status.P2P++
		status.Peer = block.peer
		status.P2PHeight = status.Height
		status.P2PTxs += int64(len(block.block.Data.Txs))
	} else {
		status.Fallback++
	}
	status.Packets += ok
	status.Unproven += bad
	o.last = tip
	o.mu.Lock()
	if !status.ProofOnly {
		o.publish(o.observer.Snapshot(), tip.header.Height, cache)
	}
	if nextKeys != nil {
		o.pathKeys = nextKeys
	}
	o.status = status
	o.active = index
	o.history[status.Height] = tip
	if status.ProofOnly {
		for n := range o.history {
			if n < status.Height-ibc.MaxBlocks {
				delete(o.history, n)
			}
		}
	} else {
		delete(o.history, status.Height-ibc.MaxBlocks)
	}
	o.mu.Unlock()
	if o.onCommit != nil {
		if status.ProofOnly {
			// Wake the commitment check even when the provider prunes block results.
			o.onCommit(ibc.Snapshot{Chain: o.cfg.Chain})
		} else {
			o.onCommit(o.observer.Snapshot())
		}
	}
	if status.ProofHeight == h || ok+bad > 0 || status.P2P == 1 && matched {
		slog.Info("verified IBC-only block", "chain", status.Chain, "height", status.Height, "store_height", status.ProofHeight, "p2p_blocks", status.P2P, "packets", ok, "unproven", bad)
	}
	return nil
}

func checkResults(res *core.ResultBlockResults, tip cm.SignedHeader) error {
	return checkResultRoot(res, tip.Height-1, tip.LastResultsHash)
}
func checkResultRoot(res *core.ResultBlockResults, height int64, hash []byte) error {
	if res == nil || res.Height != height {
		return errors.New("wrong result height")
	}
	for _, tx := range res.TxsResults {
		if tx == nil {
			return errors.New("missing tx result")
		}
	}
	if !bytes.Equal(cm.NewResults(res.TxsResults).Hash(), hash) {
		return errors.New("transaction results hash mismatch")
	}
	return nil
}

func (o *onlyReader) lookup(h *int64) (*checkedBlock, Source, error) {
	o.mu.RLock()
	defer o.mu.RUnlock()
	height := o.status.Height
	if h != nil {
		height = *h
	}
	b := o.history[height]
	if b == nil {
		return nil, nil, errors.New("outside verified header window")
	}
	return b, o.sources[o.active], nil
}
func (o *onlyReader) Commit(_ context.Context, h *int64) (*core.ResultCommit, error) {
	b, _, e := o.lookup(h)
	if e != nil {
		return nil, e
	}
	return &core.ResultCommit{SignedHeader: b.header}, nil
}
func (o *onlyReader) Validators(ctx context.Context, h *int64, page, per *int) (*core.ResultValidators, error) {
	// An ICS-07 update needs the validator set immediately after the
	// counterparty's trusted height, which may predate the local ring.
	// The receiving light client authenticates these pages against its
	// trusted NextValidatorsHash before using any of their voting power.
	tip, n, e := o.lookup(nil)
	if e != nil {
		return nil, e
	}
	if h == nil {
		h = &tip.header.Height
	}
	if *h < 1 || *h > tip.header.Height || page != nil && (*page < 1 || *page > 10000) || per != nil && (*per < 1 || *per > 100) {
		return nil, errors.New("invalid validator request")
	}
	return n.Validators(ctx, h, page, per)
}
func (o *onlyReader) BlockResults(ctx context.Context, h *int64) (*core.ResultBlockResults, error) {
	if h == nil {
		return nil, errors.New("height required")
	}
	next := *h + 1
	b, n, e := o.lookup(&next)
	var hash []byte
	if e == nil {
		hash = b.header.LastResultsHash
		if c := o.reads(next); c != nil && c.results != nil {
			return c.results, nil
		}
	} else {
		tip, active, err := o.lookup(nil)
		if err != nil || *h < 1 || *h >= tip.header.Height || tip.header.Height-*h > ibc.MaxBlocks {
			return nil, e
		}
		n = active
		hash = o.anchors[*h]
		if len(hash) != 32 {
			// Legacy checkpoints lack roots. Reverify the exact header from the configured pin.
			if next <= o.cfg.IBCOnly.Height {
				return nil, e
			}
			now := time.Now()
			pin, err := o.checked(ctx, n, &o.cfg.IBCOnly.Height, nil, now)
			if err != nil {
				return nil, err
			}
			historical, err := o.checked(ctx, n, &next, pin, now)
			if err != nil {
				return nil, err
			}
			hash = historical.header.LastResultsHash
		}
	}
	r, e := resultRead(ctx, n, *h)
	if e != nil {
		return nil, e
	}
	return r, checkResultRoot(r, *h, hash)
}
func (o *onlyReader) ABCIQueryWithOptions(ctx context.Context, path string, key cbytes.HexBytes, opts rpc.ABCIQueryOptions) (*core.ResultABCIQuery, error) {
	next := opts.Height + 1
	b, n, e := o.lookup(&next)
	if e != nil {
		return nil, e
	}
	return (checkedStore{o.reads(next), n, b.header}).ABCIQueryWithOptions(ctx, path, key, opts)
}

// Keep the packet cursor close to the tip when block hints disappear.
// A caught-up reader only polls commit. Results still require H+1.
func packetPollDelay(age time.Duration, waiting bool) time.Duration {
	if waiting {
		return 500 * time.Millisecond
	}
	if age > 10*time.Second {
		return 200 * time.Millisecond
	}
	return time.Second
}

func (o *onlyReader) loop(ctx context.Context, blocks <-chan blockHint) error {
	timer := time.NewTimer(0)
	defer timer.Stop()
	var pending blockHint
	for {
		var hint blockHint
		select {
		case <-ctx.Done():
			return nil
		case hint = <-blocks:
			if o.onCommit != nil && o.cfg.IBCOnly.ProofOnly && o.last != nil && time.Since(o.last.header.Time) < 6*time.Second {
				continue
			}
		case <-timer.C:
			hint = pending
			pending = blockHint{}
		}
		if hint.block != nil && (hint.block.Height <= o.cfg.IBCOnly.Height || o.last != nil && hint.block.Height <= o.last.header.Height) {
			continue
		}
		previous := o.last
		success, waiting := false, false
		for i := range o.sources {
			idx := (o.active + i) % len(o.sources)
			check, cancel := context.WithTimeout(ctx, 45*time.Second)
			err := o.step(check, idx, hint)
			cancel()
			if errors.Is(err, errAwaitCommit) {
				waiting = true
				pending = hint
				break
			}
			if err == nil {
				pending = blockHint{}
				success = true
				if o.cfg.IBCOnly.Fast && !o.cfg.IBCOnly.ProofOnly && previewCurrent(previous, o.last, time.Now()) {
					go o.prefetch(ctx, idx, o.last.header.Height)
				}
				break
			}
			if ctx.Err() != nil {
				return nil
			}
			o.mu.Lock()
			o.status.Failures++
			o.mu.Unlock()
			slog.Warn("IBC-only deferred", "provider", idx, "err", err)
		}
		delay := 4 * time.Second
		if waiting {
			delay = 2 * time.Second
		}
		if success {
			delay = 9 * time.Second
			if len(o.cfg.IBCOnly.BlockPeers) == 0 {
				delay = 6 * time.Second
			}
			if time.Since(o.last.header.Time) > 25*time.Second || hint.block != nil && hint.block.Height > o.last.header.Height {
				delay = 200 * time.Millisecond
			}
		}
		if (success || waiting) && !o.cfg.IBCOnly.ProofOnly && o.last != nil && o.onCommit == nil {
			delay = min(delay, packetPollDelay(time.Since(o.last.header.Time), waiting))
			if o.cfg.IBCOnly.Fast {
				if waiting {
					delay = 190 * time.Millisecond
				} else {
					delay = min(delay, 550*time.Millisecond)
				}
			}
		}
		if !success && !waiting && o.onCommit != nil {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(10 * time.Second):
			}
		}
		timer.Reset(delay)
	}
}
func runOnly(ctx context.Context, c Config) error { return runObserver(ctx, c, nil, nil) }

// RunTestObserver exposes verified block notifications in-process. No signing
// authority is passed to the reader. The callback must never block ingestion.
func RunTestObserver(ctx context.Context, c Config, notify func(ibc.Snapshot), transport http.RoundTripper) error {
	if c.IBCOnly == nil || notify == nil {
		return errors.New("missing IBC-only configuration or callback")
	}
	switch c.Chain {
	case ibc.Pledge2Chain:
		if c.IBCOnly.Height != ibc.Pledge2Height || c.IBCOnly.Hash != ibc.Pledge2Hash {
			return errors.New("wrong Pledge-2 pin")
		}
	case "provider", "osmo-test-5":
	default:
		return errors.New("unsupported testnet")
	}
	if err := c.validateReader(false, true); err != nil {
		return err
	}
	return runObserver(ctx, c, notify, transport)
}
func runObserver(ctx context.Context, c Config, notify func(ibc.Snapshot), transport http.RoundTripper) error {
	obs, e := c.onlyObserver()
	if e != nil {
		return e
	}
	o := &onlyReader{onCommit: notify, cfg: c, observer: obs, history: map[int64]*checkedBlock{}, status: onlyStatus{Chain: c.Chain}}
	if e = o.restore(); e != nil {
		return e
	}
	for _, addr := range c.IBCOnly.Providers {
		hc := &http.Client{Transport: transport, Timeout: 8 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		n, e := cmhttp.NewWithClient(addr, "/websocket", hc)
		if e != nil {
			return e
		}
		o.sources = append(o.sources, n)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	group, run := errgroup.WithContext(ctx)
	blocks := make(chan blockHint, 8)
	for _, peer := range c.IBCOnly.BlockPeers {
		group.Go(func() error {
			for run.Err() == nil {
				err := followBlocks(run, c.Chain, peer, blocks)
				if run.Err() != nil {
					break
				}
				slog.Warn("block peer retry", "err", err)
				select {
				case <-run.Done():
					return nil
				case <-time.After(15 * time.Second):
				}
			}
			return nil
		})
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(o.state())
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if !o.ready() {
			http.Error(w, "waiting for verified IBC state", 503)
			return
		}
		w.WriteHeader(204)
	})
	if !c.IBCOnly.ProofOnly {
		// Loopback only. The mesh and relay snapshot never carry discovery.
		mux.HandleFunc("GET /ibc/discovery", o.discovery)
		if c.IBCOnly.Fast {
			mux.HandleFunc("GET /ibc/preview", o.previews)
		}
	}
	mux.Handle("/", readOnlyHandler(o, o.snapshot, true))
	u, _ := url.Parse(c.RPC)
	srv := &http.Server{Addr: u.Host, Handler: mux, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 30 * time.Second}
	group.Go(func() error {
		err := srv.ListenAndServe()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	})
	group.Go(func() error { <-run.Done(); return srv.Close() })
	if c.Mesh != (Mesh{}) {
		tls, e := c.Mesh.config()
		if e != nil {
			return e
		}
		remote := &http.Server{Addr: c.Mesh.Listen, Handler: peerHandler(o, o.snapshot), TLSConfig: tls, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 30 * time.Second}
		group.Go(func() error {
			err := remote.ListenAndServeTLS("", "")
			if errors.Is(err, http.ErrServerClosed) {
				return nil
			}
			return err
		})
		group.Go(func() error { <-run.Done(); return remote.Close() })
	}
	group.Go(func() error { return o.loop(run, blocks) })
	return group.Wait()
}
