//go:build ibcsim

package relay

import (
	"context"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	core "github.com/cometbft/cometbft/rpc/core/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	tr "github.com/cosmos/ibc-go/v8/modules/apps/transfer/types"
	cl "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	ch "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	sim "github.com/cosmos/ibc-go/v8/testing"
	"github.com/stretchr/testify/require"
)

type countedPeer struct {
	Source
	reads int
}

func (p *countedPeer) BlockResults(ctx context.Context, h *int64) (*core.ResultBlockResults, error) {
	p.reads++
	return p.Source.BlockResults(ctx, h)
}

func TestBlockRoundTrip(t *testing.T) {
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
	for _, n := range []*simSource{a, b} {
		var err error
		n.observer, err = ibc.New(n.ChainID, []ibc.Route{{A: src, B: dst}})
		require.NoError(t, err)
	}
	c.CurrentTime = time.Now().UTC().Add(-45 * time.Second)
	c.UpdateTime()
	c.CommitBlock(a.TestChain, b.TestChain)
	sender, receiver := a.SenderAccount.GetAddress(), b.SenderAccount.GetAddress()
	coin := sdk.NewInt64Coin(sdk.DefaultBondDenom, 100000)
	transfer := func() sdk.Msg {
		return tr.NewMsgTransfer("transfer", src.Channel, coin, sender.String(), receiver.String(), cl.ZeroHeight(), uint64(time.Now().Add(time.Hour).UnixNano()), "")
	}
	a.execute(transfer(), transfer(), transfer())
	relay := func(local, peer *simSource, here, there ibc.End, kind string) {
		c.CommitBlock(local.TestChain)
		todo := jobs(ibc.Route{A: here, B: there}, local.observer.Snapshot(), peer.observer.Snapshot())
		orderJobs(todo)
		group := blockJobs(todo, nil, 8, time.Now())
		require.Len(t, group, 3)
		p := &countedPeer{Source: remoteFixture(t, peer, there.Chain)}
		var l *ledger
		msgs, err := l.prepareBlock(t.Context(), local, p, here, there, group, local.SenderAccount.GetAddress().String())
		require.NoError(t, err)
		require.Equal(t, 1, p.reads)
		require.Len(t, msgs, 4)
		require.IsType(t, &cl.MsgUpdateClient{}, msgs[0])
		for _, m := range msgs[1:] {
			if kind == "recv" {
				require.IsType(t, &ch.MsgRecvPacket{}, m)
			} else {
				require.IsType(t, &ch.MsgAcknowledgement{}, m)
			}
		}
		local.execute(msgs...)
		t.Logf("%s accepted one client update and three %s messages", here.Chain, kind)
	}
	relay(b, a, dst, src, "recv")
	denom := tr.ParseDenomTrace("transfer/" + dst.Channel + "/" + coin.Denom).IBCDenom()
	require.Equal(t, coin.Amount.MulRaw(3), b.GetSimApp().BankKeeper.GetBalance(b.GetContext(), receiver, denom).Amount)
	relay(a, b, src, dst, "ack")
	for seq := uint64(1); seq <= 3; seq++ {
		require.Empty(t, a.App.GetIBCKeeper().ChannelKeeper.GetPacketCommitment(a.GetContext(), "transfer", src.Channel, seq))
	}
}
