package relay

import (
	"context"
	channel "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	abci "github.com/cometbft/cometbft/abci/types"
	cmbytes "github.com/cometbft/cometbft/libs/bytes"
	rpc "github.com/cometbft/cometbft/rpc/client"
	core "github.com/cometbft/cometbft/rpc/core/types"
	cm "github.com/cometbft/cometbft/types"
	host "github.com/cosmos/ibc-go/v8/modules/core/24-host"
)

func sourceFixture(t *testing.T) (*onlyReader, *prepareNode) {
	t.Helper()
	a, b := ibc.End{Chain: "example-4", Channel: "channel-16"}, ibc.End{Chain: "phoenix-1", Channel: "channel-3"}
	n := newPrepareNode(t, a, b, "07-tendermint-1", "07-tendermint-7")
	n.seal(t, a.Chain, time.Now().UTC().Add(-time.Second))
	c := Config{Chain: a.Chain, RPC: "http://127.0.0.1:8871", Routes: []ibc.Route{{A: a, B: b}}, IBCOnly: &IBCOnly{Providers: []string{"https://example.org/rpc"}, Period: 3600, Height: 3, Hash: n.tip.Header.Hash().String(), File: filepath.Join(t.TempDir(), "checkpoint")}}
	obs, err := ibc.New(c.Chain, c.Routes)
	if err != nil {
		t.Fatal(err)
	}
	return &onlyReader{cfg: c, observer: obs, sources: []Source{n}, history: map[int64]*checkedBlock{}}, n
}
func TestOnlyIsolation(t *testing.T) {
	o, _ := sourceFixture(t)
	if _, e := o.cfg.validate(false); e != nil {
		t.Fatal(e)
	}
	if _, e := o.cfg.validate(true); e == nil {
		t.Fatal("live mode accepted")
	}
	for _, change := range []func(*Config){
		func(c *Config) { c.Tx = &tx.Config{} }, func(c *Config) { c.Standby = true }, func(c *Config) { c.RPC = "http://0.0.0.0:8871" },
		func(c *Config) { c.IBCOnly.Providers = []string{"http://example.org"} }, func(c *Config) { c.IBCOnly.BlockPeers = []string{"bad@127.0.0.1:26656"} },
		func(c *Config) { c.IBCOnly.Hash = "bad" }, func(c *Config) { c.Chain = ibc.Pledge2Chain }, func(c *Config) { c.IBCOnly.Period = 0 },
	} {
		c := o.cfg
		v := *c.IBCOnly
		c.IBCOnly = &v
		change(&c)
		if _, err := c.validate(false); err == nil {
			t.Fatal("unsafe or invalid mode accepted")
		}
	}
}
func TestOnlyAnchor(t *testing.T) {
	o, n := sourceFixture(t)
	verify := func() error { _, e := o.checked(t.Context(), n, &o.cfg.IBCOnly.Height, nil, time.Now()); return e }
	if err := verify(); err != nil {
		t.Fatal(err)
	}
	if _, e := o.checked(t.Context(), n, nil, nil, time.Now().Add(2*time.Hour)); e == nil {
		t.Fatal("expired pin")
	}
	pin := o.cfg.IBCOnly.Hash
	o.cfg.IBCOnly.Hash = strings.Repeat("ff", 32)
	if verify() == nil {
		t.Fatal("wrong pin")
	}
	o.cfg.IBCOnly.Hash = pin
	n.tip.Commit.Signatures[0].Signature[0] ^= 1
	if verify() == nil {
		t.Fatal("bad commit")
	}
}

type tamperStore struct{ Source }

func (s tamperStore) ABCIQueryWithOptions(ctx context.Context, p string, key cmbytes.HexBytes, opt rpc.ABCIQueryOptions) (*core.ResultABCIQuery, error) {
	r, e := s.Source.ABCIQueryWithOptions(ctx, p, key, opt)
	if e == nil {
		r.Response.Value = []byte("changed")
	}
	return r, e
}
func TestOnlyCheckedStore(t *testing.T) {
	o, n := sourceFixture(t)
	s := checkedStore{nil, n, n.tip.SignedHeader}
	r := o.cfg.Routes[0]
	if _, e := checkPath(t.Context(), s, r.A, r.B, 2); e != nil {
		t.Fatal(e)
	}
	if _, e := checkPath(t.Context(), s, r.A, r.B, 3); e == nil {
		t.Fatal("wrong proof height")
	}
	if b, e := read(t.Context(), s, host.PacketReceiptKey("transfer", r.A.Channel, 42), 2); e != nil || len(b) != 0 {
		t.Fatal("absence proof", e)
	}
	s.source = tamperStore{n}
	if _, e := read(t.Context(), s, host.ChannelKey("transfer", r.A.Channel), 2); e == nil {
		t.Fatal("tampered state")
	}
}
func TestOnlyResume(t *testing.T) {
	o, n := sourceFixture(t)
	o.observer.Observe(o.cfg.Chain, 2, "rpc", n.tip.Time, []byte(`{"height":"2"}`))
	if err := o.save(n.tip.SignedHeader); err != nil {
		t.Fatal(err)
	}
	o.observer, _ = ibc.New(o.cfg.Chain, o.cfg.Routes)
	if err := o.restore(); err != nil {
		t.Fatal(err)
	}
	if o.last.header.Height != 3 || o.observer.Snapshot().Blocks[0].Height != 2 || o.ready() {
		t.Fatal("bad resume state")
	}
	o.cfg.IBCOnly.Hash = strings.Repeat("AB", 32)
	if err := o.restore(); err == nil {
		t.Fatal("reused wrong checkpoint")
	}
	if err := os.WriteFile(o.cfg.IBCOnly.File, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := o.restore(); err == nil {
		t.Fatal("ignored corrupt state")
	}
}
func TestOnlyResults(t *testing.T) {
	_, n := sourceFixture(t)
	r := &core.ResultBlockResults{Height: 2, TxsResults: []*abci.ExecTxResult{{Code: 0}}}
	h := n.tip.SignedHeader
	h.LastResultsHash = cm.NewResults(r.TxsResults).Hash()
	if e := checkResults(r, h); e != nil {
		t.Fatal(e)
	}
	r.TxsResults[0].Code = 1
	if checkResults(r, h) == nil {
		t.Fatal("changed tx code")
	}
}

func TestOnlyWaitForPublication(t *testing.T) {
	o, n := sourceFixture(t)
	now := time.Now()
	prev := &checkedBlock{header: n.tip.SignedHeader, validators: n.vals}
	h := prev.header.Height + 1
	if _, err := o.checked(t.Context(), n, &h, prev, now); err != errAwaitCommit {
		t.Fatalf("same fresh head must not fail over: %v", err)
	}
	if _, err := o.checked(t.Context(), n, &h, prev, now.Add(time.Minute)); err == nil || err == errAwaitCommit {
		t.Fatal("stalled provider should fail over")
	}
	_, other := sourceFixture(t)
	if _, err := o.checked(t.Context(), other, &h, prev, now); err == nil || err == errAwaitCommit {
		t.Fatal("conflicting head must not look like a delay")
	}
}

func TestAwaitChannel(t *testing.T) {
	o, _ := sourceFixture(t)
	cfg := o.cfg
	cfg.Chain = "provider"
	cfg.Routes = nil
	if _, e := cfg.validate(false); e == nil {
		t.Fatal("implicit empty route list")
	}
	cfg.IBCOnly.AwaitChannel = true
	if _, e := cfg.validate(false); e != nil {
		t.Fatal(e)
	}
	if _, e := cfg.validate(true); e == nil {
		t.Fatal("broadcast accepted")
	}
	obs, e := cfg.onlyObserver()
	if e != nil {
		t.Fatal(e)
	}
	obs.Observe(cfg.Chain, 2, "rpc", time.Now(), []byte(`{"height":"2","txs_results":[]}`))
	if s := obs.Snapshot(); len(s.Blocks) != 1 || len(s.Events) != 0 {
		t.Fatal(s)
	}
	r := onlyReader{cfg: cfg, status: onlyStatus{Height: 3, Time: time.Now(), ProofHeight: 2}}
	if r.ready() {
		t.Fatal("no counter proof")
	}
	a, b := o.cfg.Routes[0].A, o.cfg.Routes[0].B
	for _, v := range [][]byte{nil, {1}, {0, 0, 0, 0, 0, 0, 0, 0}, {0, 0, 0, 0, 0, 0, 1, 2}} {
		n := newPrepareNode(t, a, b, "07-tendermint-1", "07-tendermint-2")
		if v != nil {
			n.kv.Set([]byte(channel.KeyNextChannelSequence), v)
		}
		n.seal(t, cfg.Chain, time.Now().UTC())
		seq, e := verifiedSequence(t.Context(), checkedStore{nil, n, n.tip.SignedHeader})
		if len(v) != 8 {
			if e == nil {
				t.Fatal("accepted invalid counter")
			}
			continue
		}
		if e != nil || seq != uint64(v[6])*256+uint64(v[7]) {
			t.Fatal(seq, e)
		}
		r.status.Sequence = &seq
		if !r.ready() {
			t.Fatal("valid counter proof")
		}
		if _, e := verifiedSequence(t.Context(), checkedStore{nil, tamperStore{n}, n.tip.SignedHeader}); e == nil {
			t.Fatal("accepted tampered counter")
		}
	}
	cfg.Routes = o.cfg.Routes
	if _, e := cfg.validate(false); e == nil {
		t.Fatal("routes accepted")
	}
	cfg.Routes = nil
	cfg.Chain = ibc.Pledge2Chain
	if _, e := cfg.validate(false); e == nil {
		t.Fatal("shared rehearsal chain accepted")
	}
}
func TestProofOnlyIsolation(t *testing.T) {
	o, n := sourceFixture(t)
	o.cfg.IBCOnly.ProofOnly = true
	if e := o.save(n.tip.SignedHeader); e != nil {
		t.Fatal(e)
	}
	if e := o.restore(); e != nil {
		t.Fatal(e)
	}
	o.status = onlyStatus{Height: 3, ProofHeight: 2, Paths: 1, Time: time.Now(), ProofOnly: true}
	if !o.ready() {
		t.Fatal("proof reader not ready")
	}
	if _, err := o.snapshot(t.Context()); err == nil {
		t.Fatal("proof-only exposed a packet feed")
	}
	o.cfg.IBCOnly.ProofOnly = false
	if err := o.restore(); err == nil {
		t.Fatal("packet reader resumed from sampled checkpoint")
	}
}

func TestCheckpointRetainsPacketResultRoot(t *testing.T) {
	o, n := sourceFixture(t)
	r := o.cfg.Routes[0]
	h := int64(1)
	snap := ibc.Snapshot{Chain: o.cfg.Chain, Blocks: []ibc.Clock{{Height: 1, Seen: 1}, {Height: 2, Seen: 2}}, Events: []ibc.Event{{Kind: ibc.Send, Height: h, Seen: 1, Src: r.A, Dst: r.B, Sequence: "1"}}}
	if err := o.observer.Restore(snap, 2); err != nil {
		t.Fatal(err)
	}
	n.block = &core.ResultBlockResults{Height: h, TxsResults: []*abci.ExecTxResult{{Code: 0}}}
	o.history[2] = &checkedBlock{header: cm.SignedHeader{Header: &cm.Header{Height: 2, LastResultsHash: cm.NewResults(n.block.TxsResults).Hash()}}}
	if err := o.save(n.tip.SignedHeader); err != nil {
		t.Fatal(err)
	}
	o.history = map[int64]*checkedBlock{}
	if err := o.restore(); err != nil {
		t.Fatal(err)
	}
	o.status.Height = 3
	if _, err := o.BlockResults(t.Context(), &h); err != nil {
		t.Fatal(err)
	}
	n.block.TxsResults[0].Code = 4
	if _, err := o.BlockResults(t.Context(), &h); err == nil {
		t.Fatal("accepted altered results after restart")
	}
}

func TestSettledHintsNeedNoHistoricalPeer(t *testing.T) {
	o, n := sourceFixture(t)
	r := o.cfg.Routes[0]
	for _, kind := range []string{"recv", "ack"} {
		e := ibc.Event{Kind: ibc.WriteAck, Height: 1, Sequence: "862", Src: r.A, Dst: r.B}
		if kind == "recv" {
			e.Kind, e.Src, e.Dst = ibc.Send, r.B, r.A
			n.kv.Set(host.PacketReceiptKey("transfer", r.A.Channel, 862), []byte{1})
			n.store.Commit()
			n.tip.Height = 4
		}
		if _, err := Prepare(t.Context(), n, nil, r.A, r.B, Job{Kind: kind, Hint: e}, "test"); err != ErrDone {
			t.Fatalf("%s: %v", kind, err)
		}
	}
}

func TestPublishedReadsSurviveProviderFailure(t *testing.T) {
	o, n := sourceFixture(t)
	tip := n.tip.SignedHeader
	h := tip.Height - 1
	r := &core.ResultBlockResults{Height: h, TxsResults: []*abci.ExecTxResult{{Code: 0}}}
	tip.LastResultsHash = cm.NewResults(r.TxsResults).Hash()
	if err := checkResults(r, tip); err != nil {
		t.Fatal(err)
	}
	c := &recentReads{results: r}
	k := host.ChannelKey("transfer", o.cfg.Routes[0].A.Channel)
	if _, e := read(t.Context(), checkedStore{c, n, tip}, k, h); e != nil {
		t.Fatal(e)
	}
	o.history[tip.Height] = &checkedBlock{header: tip}
	o.publish(ibc.Snapshot{Chain: o.cfg.Chain, Blocks: []ibc.Clock{{Height: h}}}, tip.Height, c)
	o.status = onlyStatus{Height: tip.Height, Time: time.Now(), Paths: 1, ProofHeight: h}
	o.sources[0] = tamperStore{n}
	if _, e := read(t.Context(), o, k, h); e != nil {
		t.Fatal(e)
	}
	if _, e := read(t.Context(), o, k, h-1); e == nil {
		t.Fatal("cross height hit")
	}
	if got, e := o.BlockResults(t.Context(), &h); e != nil || got != r {
		t.Fatal("reread published results", e)
	}
	snap, e := o.snapshot(t.Context())
	if e != nil || len(snap.Blocks) != 1 || snap.Blocks[0].Height != h {
		t.Fatal(e)
	}
	snap.Blocks[0].Height++
	if o.published.Blocks[0].Height != h {
		t.Fatal("snapshot not isolated")
	}
	o.publish(ibc.Snapshot{}, tip.Height+6, &recentReads{})
	if o.reads(tip.Height) != nil {
		t.Fatal("old cache retained")
	}
}

func TestPacketPollWithoutHints(t *testing.T) {
	if packetPollDelay(6*time.Second, false) != time.Second || packetPollDelay(12*time.Second, false) != 200*time.Millisecond || packetPollDelay(7*time.Second, true) != 500*time.Millisecond {
		t.Fatal("missing packet poll or backoff")
	}
}

func TestPrefetchBoundaries(t *testing.T) {
	o, n := sourceFixture(t)
	o.pending = &pendingReads{index: 0, height: 100}
	if o.prefetched(1, 100) != nil || o.prefetched(0, 101) != nil || o.prefetched(0, 100) == nil {
		t.Fatal("reused different source or height")
	}
	if _, err := o.BlockResults(t.Context(), &o.pending.height); err == nil {
		t.Fatal("speculative data leaked to verified RPC")
	}
	_ = n
}

func TestPathPrefetchStillVerifies(t *testing.T) {
	o, n := sourceFixture(t)
	k := host.ChannelKey("transfer", o.cfg.Routes[0].A.Channel)
	keys := []string{string(k)}
	queries := prefetchQueries(t.Context(), n, 2, keys)
	if len(queries) != 1 {
		t.Fatal("missing pinned query")
	}
	store := func(src Source) checkedStore {
		return checkedStore{&recentReads{pending: &pendingReads{queries: queries}}, src, n.tip.SignedHeader}
	}
	// The fallback returns bad data. A verified prefetch should avoid it.
	if _, e := read(t.Context(), store(tamperStore{n}), k, 2); e != nil {
		t.Fatal(e)
	}
	queries[string(k)].Response.Height = 1
	if _, e := read(t.Context(), store(tamperStore{n}), k, 2); e == nil {
		t.Fatal("wrong height")
	}
	queries[string(k)].Response.Height = 2
	queries[string(k)].Response.Value = []byte("changed")
	if _, e := read(t.Context(), store(tamperStore{n}), k, 2); e == nil {
		t.Fatal("accepted invalid proof")
	}
	if _, e := read(t.Context(), store(n), k, 2); e != nil {
		t.Fatal("failed normal read fallback", e)
	}
}

func TestPreviewCurrent(t *testing.T) {
	stamp := time.Unix(1700000000, 0)
	block := func(height int64, at time.Time) *checkedBlock {
		return &checkedBlock{header: cm.SignedHeader{Header: &cm.Header{Height: height, Time: at}}}
	}
	tip := block(100, stamp)
	for _, tt := range []struct {
		name string
		prev *checkedBlock
		age  time.Duration
		want bool
	}{
		{"bootstrap", nil, 5 * time.Second, true},
		{"bootstrap stale", nil, 6 * time.Second, false},
		{"no advance", tip, time.Millisecond, false},
		{"gap", block(98, stamp.Add(-12*time.Second)), 7 * time.Second, false},
		{"fast", block(99, stamp.Add(-time.Second)), 6 * time.Second, false},
		{"one slow interval", block(99, stamp.Add(-6*time.Second)), 6800 * time.Millisecond, true},
		{"behind", block(99, stamp.Add(-6*time.Second)), 9 * time.Second, false},
		{"halt", block(99, stamp.Add(-time.Hour)), 12 * time.Second, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := previewCurrent(tt.prev, tip, stamp.Add(tt.age)); got != tt.want {
				t.Fatalf("previewCurrent = %v, want %v", got, tt.want)
			}
		})
	}
}
