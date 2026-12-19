//go:build ibcsim

package main

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay"
	abci "github.com/cometbft/cometbft/abci/types"
	cb "github.com/cometbft/cometbft/libs/bytes"
	rpc "github.com/cometbft/cometbft/rpc/client"
	core "github.com/cometbft/cometbft/rpc/core/types"
	cm "github.com/cometbft/cometbft/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	"github.com/cosmos/gogoproto/proto"
	tr "github.com/cosmos/ibc-go/v8/modules/apps/transfer/types"
	cl "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	ch "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	sim "github.com/cosmos/ibc-go/v8/testing"
	"github.com/stretchr/testify/require"
)

// Only in-memory SDK applications, test accounts and local commit stores.
type simSource struct {
	*sim.TestChain

	result *core.ResultBlockResults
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

	s.Coordinator.CommitBlock(s.TestChain)
}
func TestRecoveryRoundTrip(t *testing.T) {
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
	c.CurrentTime = time.Now().UTC().Add(-59 * time.Second)
	c.UpdateTime()
	c.CommitBlock(a.TestChain, b.TestChain)
	sender, receiver := a.SenderAccount.GetAddress(), b.SenderAccount.GetAddress()
	coin := sdk.NewInt64Coin(sdk.DefaultBondDenom, 100000)
	a.execute(tr.NewMsgTransfer("transfer", src.Channel, coin, sender.String(), receiver.String(), cl.ZeroHeight(), uint64(time.Now().Add(time.Hour).UnixNano()), ""))
	commitment := func() []byte {
		return a.App.GetIBCKeeper().ChannelKeeper.GetPacketCommitment(a.GetContext(), "transfer", src.Channel, 1)
	}
	require.NotEmpty(t, commitment())

	h := &recovery{nodes: map[string]RecoveryNode{a.ChainID: {Prefix: "cosmos"}, b.ChainID: {Prefix: "cosmos"}}, sources: map[string]relay.Source{a.ChainID: a, b.ChainID: b}, allowed: map[ibc.Route]bool{{A: src, B: dst}: true}, slots: make(chan struct{}, 1)}
	prepare := func(kind string, local, peer *simSource) {
		c.CommitBlock(local.TestChain)
		seq, event := "1", peer.result
		if kind == "timeout" {
			seq, event = "2", local.result
		}
		req := recoveryRequest{kind, a.ChainID, b.ChainID, src.Channel, dst.Channel, seq, strconv.FormatInt(event.Height, 10), local.SenderAccount.GetAddress().String()}
		w := postRecovery(h, req)
		require.Equal(t, 200, w.Code, w.Body.String())
		var result recoveryResult
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
		require.Equal(t, local.ChainID, result.Chain)
		require.NotEmpty(t, result.ClientID)
		require.Equal(t, result.Updates+1, len(result.Messages))
		var msgs []sdk.Msg
		for _, m := range result.Messages {
			var msg sdk.Msg
			switch m.TypeURL {
			case "/ibc.core.client.v1.MsgUpdateClient":
				msg = &cl.MsgUpdateClient{}
			case "/ibc.core.channel.v1.MsgRecvPacket":
				msg = &ch.MsgRecvPacket{}
			case "/ibc.core.channel.v1.MsgTimeout":
				msg = &ch.MsgTimeout{}
			case "/ibc.core.channel.v1.MsgAcknowledgement":
				msg = &ch.MsgAcknowledgement{}
			default:
				t.Fatal(m.TypeURL)
			}
			require.NoError(t, proto.Unmarshal(m.Value, msg))
			msgs = append(msgs, msg)
		}
		local.execute(msgs...)
	}
	prepare("recv", b, a)
	denom := tr.ParseDenomTrace("transfer/" + dst.Channel + "/" + coin.Denom).IBCDenom()
	require.Equal(t, coin.Amount, b.GetSimApp().BankKeeper.GetBalance(b.GetContext(), receiver, denom).Amount)
	prepare("ack", a, b)
	require.Empty(t, commitment())
	// Unreceived packet. Require its height deadline, then verify the exact
	// non-membership proof survives the wire format and refunds the sender.
	balance := a.GetSimApp().BankKeeper.GetBalance(a.GetContext(), sender, coin.Denom)
	deadline := cl.NewHeight(cl.ParseChainID(b.ChainID), uint64(b.LastHeader.Header.Height+2))
	a.execute(tr.NewMsgTransfer("transfer", src.Channel, coin, sender.String(), receiver.String(), deadline, 0, ""))
	req := recoveryRequest{"timeout", a.ChainID, b.ChainID, src.Channel, dst.Channel, "2", strconv.FormatInt(a.result.Height, 10), sender.String()}
	require.Equal(t, 409, postRecovery(h, req).Code)
	c.CommitBlock(b.TestChain)
	c.CommitBlock(b.TestChain)
	prepare("timeout", a, b)
	require.Equal(t, balance, a.GetSimApp().BankKeeper.GetBalance(a.GetContext(), sender, coin.Denom))
}
