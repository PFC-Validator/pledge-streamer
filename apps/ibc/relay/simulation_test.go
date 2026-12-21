//go:build ibcsim

package relay

import (
	"context"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	abci "github.com/cometbft/cometbft/abci/types"
	cb "github.com/cometbft/cometbft/libs/bytes"
	cjson "github.com/cometbft/cometbft/libs/json"
	rpc "github.com/cometbft/cometbft/rpc/client"
	core "github.com/cometbft/cometbft/rpc/core/types"
	cm "github.com/cometbft/cometbft/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	tr "github.com/cosmos/ibc-go/v8/modules/apps/transfer/types"
	cl "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	ch "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	sim "github.com/cosmos/ibc-go/v8/testing"
	"github.com/stretchr/testify/require"
)

// Only in-memory SDK applications, test accounts and local commit stores.
type simSource struct {
	*sim.TestChain
	observer *ibc.Observer
	result   *core.ResultBlockResults
}

func (s *simSource) Commit(ctx context.Context, h *int64) (*core.ResultCommit, error) {
	hdr, err := cm.SignedHeaderFromProto(s.LastHeader.SignedHeader)
	if err != nil {
		return nil, err
	}
	if h != nil {
		require.Equal(s.TB, *h, hdr.Height)
	}
	return &core.ResultCommit{SignedHeader: *hdr}, nil
}
func (s *simSource) Validators(ctx context.Context, h *int64, page, per *int) (*core.ResultValidators, error) {
	vals := s.Vals.Validators
	return &core.ResultValidators{BlockHeight: *h, Count: len(vals), Total: len(vals), Validators: vals}, nil
}
func (s *simSource) BlockResults(ctx context.Context, h *int64) (*core.ResultBlockResults, error) {
	require.Equal(s.TB, *h, s.result.Height)
	return s.result, nil
}
func (s *simSource) ABCIQueryWithOptions(ctx context.Context, path string, key cb.HexBytes, opt rpc.ABCIQueryOptions) (*core.ResultABCIQuery, error) {
	q, err := s.App.Query(ctx, &abci.RequestQuery{Path: path, Data: key, Height: opt.Height, Prove: opt.Prove})
	if err != nil {
		return nil, err
	}
	return &core.ResultABCIQuery{Response: *q}, nil
}
func (s *simSource) execute(msgs ...sdk.Msg) {
	result, err := s.SendMsgs(msgs...)
	require.NoError(s.TB, err)
	s.result = &core.ResultBlockResults{Height: s.LastHeader.Header.Height, TxsResults: []*abci.ExecTxResult{result}}
	raw, err := cjson.Marshal(s.result)
	require.NoError(s.TB, err)
	s.observer.Observe(s.ChainID, s.result.Height, "rpc", s.LastHeader.Header.Time, raw)
	s.Coordinator.CommitBlock(s.TestChain)
}
func TestStreamerRoundTrip(t *testing.T) {
	for _, depth := range []int{0, maxJobs - 2, maxJobs} {
		t.Run(strconv.Itoa(depth), func(t *testing.T) { roundTrip(t, depth) })
	}
}

func roundTrip(t *testing.T, depth int) {
	c := sim.NewCoordinator(t, 0)
	c.CurrentTime = time.Now().UTC().Add(-3 * time.Minute)
	makeChain := func(id string, n uint64) *simSource {
		x := sim.NewTestChain(t, c, id)
		c.Chains[id] = x
		x.App.GetIBCKeeper().ChannelKeeper.SetNextChannelSequence(x.GetContext(), n)
		return &simSource{TestChain: x}
	}
	a, b := makeChain("phoenix-1", 3), makeChain("secret-4", 16)
	path := sim.NewTransferPath(a.TestChain, b.TestChain)
	c.Setup(path)
	src, dst := ibc.End{Chain: a.ChainID, Channel: "channel-3"}, ibc.End{Chain: b.ChainID, Channel: "channel-16"}
	require.Equal(t, src.Channel, path.EndpointA.ChannelID)
	require.Equal(t, dst.Channel, path.EndpointB.ChannelID)
	for _, node := range []*simSource{a, b} {
		obs, err := ibc.New(node.ChainID, []ibc.Route{{A: src, B: dst}})
		require.NoError(t, err)
		node.observer = obs
	}
	c.CurrentTime = time.Now().UTC().Add(-45 * time.Second)
	c.UpdateTime()
	c.CommitBlock(a.TestChain, b.TestChain)
	sender, receiver := a.SenderAccount.GetAddress(), b.SenderAccount.GetAddress()
	coin := sdk.NewInt64Coin(sdk.DefaultBondDenom, 100000)
	a.execute(tr.NewMsgTransfer("transfer", src.Channel, coin, sender.String(), receiver.String(), cl.ZeroHeight(), uint64(time.Now().Add(time.Hour).UnixNano()), ""))
	commitment := func() []byte {
		return a.App.GetIBCKeeper().ChannelKeeper.GetPacketCommitment(a.GetContext(), "transfer", src.Channel, 1)
	}
	require.NotEmpty(t, commitment())
	relay := func(local, peer *simSource, here, there ibc.End, kind, event string) {
		c.CommitBlock(local.TestChain)
		r := ibc.Route{A: here, B: there}
		stalled := ibc.Route{A: ibc.End{Chain: here.Chain, Channel: "channel-99"}, B: ibc.End{Chain: "osmosis-1", Channel: "channel-7"}}
		l, err := openLedger(filepath.Join(t.TempDir(), "journal"), here.Chain, "sim", 1)
		require.NoError(t, err)
		defer l.lock.Close()
		routes := []ibc.Route{stalled, r}
		l.configureQueue(Config{Routes: routes})
		for i := range depth {
			j := Job{"timeout", ibc.Event{Src: stalled.A, Dst: stalled.B, Height: 1, Kind: ibc.Send, Sequence: strconv.Itoa(i + 1)}}
			l.Queue[j.id()] = j
		}
		l.reindex()
		require.NoError(t, l.save())
		// Feed one additional stalled send and let it leave the window.
		if depth == maxJobs {
			extra := ibc.Event{Src: stalled.A, Dst: stalled.B, Height: 2, Kind: ibc.Send, Sequence: strconv.Itoa(depth + 1)}
			require.ErrorIs(t, l.observeSends(routes, ibc.Snapshot{Events: []ibc.Event{extra}}), errQueueFull)
			require.NoError(t, l.observeSends(routes, ibc.Snapshot{}))
			require.Equal(t, extra.Sequence, l.Coverage[stalled.A.Channel].FirstMissing)
		}
		ls, ps := local.observer.Snapshot(), peer.observer.Snapshot()
		endpointPeer := remoteFixture(t, peer, there.Chain)
		w := worker{cfg: Config{Tx: &tx.Config{}, Race: &RaceConfig{Gas: 1200000}}, target: local, execution: &simExecution{simSource: local}, peers: map[string]*endpoint{there.Chain: endpointPeer}, signer: local.SenderAccount.GetAddress().String()}
		expected := collectJobs(r, ls, ps, false)
		require.Len(t, expected, 1)
		verified := newRow(expected[0])
		saved := w.cfg
		w.cfg = Config{Race: &RaceConfig{VerifyOnly: true}}
		require.NoError(t, w.measure(t.Context(), r, expected[0], &verified, nil))
		require.Positive(t, verified.ProofMS)
		require.Zero(t, verified.ReadyMS)
		require.Empty(t, verified.Fee)
		w.cfg = saved
		start := time.Now()
		require.NoError(t, l.observeSends(routes, ls))
		todo, err := l.track(r, ls, ps, collectJobs(r, ls, ps, false))
		require.NoError(t, err)
		queued := time.Since(start)
		require.Len(t, todo, 1)
		job := todo[0]
		require.Equal(t, kind, job.Kind)
		require.Equal(t, event, job.Hint.Kind)
		row := newRow(job)
		var msgs []sdk.Msg
		err = w.measure(t.Context(), ibc.Route{A: here, B: there}, job, &row, func(_ context.Context, _ tx.RPC, _ tx.Config, built []sdk.Msg, _ uint64) (tx.Result, error) {
			msgs = built
			return tx.Result{}, nil
		})
		require.NoError(t, err)
		require.IsType(t, &cl.MsgUpdateClient{}, msgs[0])
		if kind == "recv" {
			require.IsType(t, &ch.MsgRecvPacket{}, msgs[len(msgs)-1])
		} else {
			require.IsType(t, &ch.MsgAcknowledgement{}, msgs[len(msgs)-1])
		}
		reserveStart := time.Now()
		require.NoError(t, l.reserve(job.id(), tx.Result{TimeoutHeight: 42}))
		attempt := time.Now()
		local.execute(msgs...)

		t.Logf("depth=%d kind=%s queue_us=%d reserve_us=%d ready_to_sim_submit_us=%d", depth, kind, queued.Microseconds(), attempt.Sub(reserveStart).Microseconds(), attempt.Sub(start).Microseconds())
		t.Logf("%s accepted %d Streamer messages for %s", here.Chain, len(msgs), kind)
	}
	relay(b, a, dst, src, "recv", ibc.Send)
	denom := tr.ParseDenomTrace("transfer/" + dst.Channel + "/" + coin.Denom).IBCDenom()
	require.Equal(t, coin.Amount, b.GetSimApp().BankKeeper.GetBalance(b.GetContext(), receiver, denom).Amount)
	relay(a, b, src, dst, "ack", ibc.WriteAck)
	require.Empty(t, commitment())
}

// The rehearsal sends the prepared messages directly to the in-memory app.
// Speculative transaction metadata calls must never reach a live RPC.
type simExecution struct {
	*simSource
	txFallback
}
type txFallback struct{ tx.RPC }

func (s *simExecution) Status(context.Context) (*core.ResultStatus, error) {
	return &core.ResultStatus{}, nil
}
func (s *simExecution) Block(context.Context, *int64) (*core.ResultBlock, error) {
	panic("unexpected block query")
}
func (s *simExecution) ABCIQueryWithOptions(context.Context, string, cb.HexBytes, rpc.ABCIQueryOptions) (*core.ResultABCIQuery, error) {
	return &core.ResultABCIQuery{}, nil
}
