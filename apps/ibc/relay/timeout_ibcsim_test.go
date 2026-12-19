//go:build ibcsim

package relay

import (
	"fmt"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	sdk "github.com/cosmos/cosmos-sdk/types"
	tr "github.com/cosmos/ibc-go/v8/modules/apps/transfer/types"
	cl "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	ch "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	sim "github.com/cosmos/ibc-go/v8/testing"
	"github.com/stretchr/testify/require"
)

// Use real in-memory transfer applications and deliberately keep the
// destination below the send height. Expiry must follow the destination height or timestamp.
func TestPacketTimeoutRefund(t *testing.T) {
	type end struct {
		id      string
		channel uint64
	}
	for _, pair := range [][2]end{
		{{"phoenix-1", 3}, {"secret-4", 16}},
		{{"osmosis-1", 251}, {"phoenix-1", 1}},
		{{"osmosis-1", 88}, {"secret-4", 1}},
		{{"osmosis-1", 122}, {"injective-1", 8}},
		{{"cosmoshub-4", 141}, {"osmosis-1", 0}},
		{{"cosmoshub-4", 220}, {"injective-1", 1}},
		{{"cosmoshub-4", 339}, {"phoenix-1", 0}},
		{{"cosmoshub-4", 235}, {"secret-4", 0}},
		{{"phoenix-1", 255}, {"injective-1", 151}},
	} {
		for i := range 2 {
			from, to := pair[i], pair[1-i]
			t.Run(from.id+"/"+to.id, func(t *testing.T) {
				c := sim.NewCoordinator(t, 0)
				c.CurrentTime = time.Now().UTC().Add(-3 * time.Minute)
				makeChain := func(e end) (*simSource, ibc.End) {
					x := sim.NewTestChain(t, c, e.id)
					c.Chains[e.id] = x
					x.App.GetIBCKeeper().ChannelKeeper.SetNextChannelSequence(x.GetContext(), e.channel)
					return &simSource{TestChain: x}, ibc.End{Chain: e.id, Channel: fmt.Sprintf("channel-%d", e.channel)}
				}
				a, src := makeChain(from)
				b, dst := makeChain(to)
				path := sim.NewTransferPath(a.TestChain, b.TestChain)
				c.Setup(path)
				route := ibc.Route{A: src, B: dst}
				for _, n := range []*simSource{a, b} {
					var err error
					n.observer, err = ibc.New(n.ChainID, []ibc.Route{route})
					require.NoError(t, err)
				}
				c.CurrentTime = time.Now().UTC().Add(-52 * time.Second)
				c.UpdateTime()
				c.CommitBlock(a.TestChain, b.TestChain)
				for range 3 {
					c.CommitBlock(a.TestChain)
				}
				sender := a.SenderAccount.GetAddress()
				coin := sdk.NewInt64Coin(sdk.DefaultBondDenom, 100000)
				balance := func() sdk.Coin { return a.GetSimApp().BankKeeper.GetBalance(a.GetContext(), sender, coin.Denom) }
				before := balance()
				expiry := time.Now().UTC().Add(-13 * time.Second)
				height, stamp := cl.ZeroHeight(), uint64(expiry.UnixNano())
				if i == 1 {
					height = cl.NewHeight(cl.ParseChainID(dst.Chain), uint64(b.LastHeader.Header.Height+1))
					stamp = 0
				}
				a.execute(tr.NewMsgTransfer("transfer", src.Channel, coin, sender.String(), b.SenderAccount.GetAddress().String(), height, stamp, ""))
				require.Equal(t, before.Sub(coin), balance())
				todo := jobs(route, a.observer.Snapshot(), b.observer.Snapshot())
				require.Len(t, todo, 1)
				j := todo[0]
				require.Equal(t, "timeout", j.Kind)
				peer := remoteFixture(t, b, dst.Chain)
				prepare := func() ([]sdk.Msg, error) {
					return Prepare(t.Context(), a, peer, src, dst, j, sender.String())
				}
				_, err := prepare()
				require.ErrorIs(t, err, ErrWait)
				c.CurrentTime = expiry
				c.UpdateTime()
				c.CommitBlock(b.TestChain)
				c.CommitBlock(a.TestChain)
				require.Less(t, b.LastHeader.Header.Height, j.Hint.Height)
				msgs, err := prepare()
				require.NoError(t, err)
				timeout := msgs[len(msgs)-1].(*ch.MsgTimeout)
				require.NotEmpty(t, timeout.ProofUnreceived)
				require.Equal(t, uint64(b.LastHeader.Header.Height), timeout.ProofHeight.RevisionHeight)
				a.execute(msgs...)
				require.Equal(t, before, balance())
				require.Empty(t, a.App.GetIBCKeeper().ChannelKeeper.GetPacketCommitment(a.GetContext(), "transfer", src.Channel, 1))
				require.Empty(t, jobs(route, a.observer.Snapshot(), b.observer.Snapshot()))
				_, err = prepare()
				require.ErrorIs(t, err, ErrDone)
			})
		}
	}
}
