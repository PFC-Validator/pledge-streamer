package main

import (
	"bytes"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/light"
	rpc "github.com/cometbft/cometbft/rpc/client"
	sdk "github.com/cosmos/cosmos-sdk/types"
	cl "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	cn "github.com/cosmos/ibc-go/v8/modules/core/03-connection/types"
	ch "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	mt "github.com/cosmos/ibc-go/v8/modules/core/23-commitment/types"
	host "github.com/cosmos/ibc-go/v8/modules/core/24-host"
)

const port = "transfer"
const version = "ics20-1"

// A committed transition at H is first provable with the signed root at H+1.
func (r run) updates(src, dst *side, after int64) ([]sdk.Msg, cl.Height, []byte) {
	top := r.head(src, after)
	h := height(src.Chain, top.Height)
	msgs, root, e := light.Update(r.ctx, src.node, dst.node, src.Chain, dst.Chain, dst.client, h, dst.Address)
	check(e)
	require(bytes.Equal(root, top.AppHash), "conflicting app hash at %s", h)
	return msgs, h, root
}

func (r run) membership(src, dst *side, after int64, key []byte) ([]sdk.Msg, cl.Height, []byte, []byte) {
	msgs, h, root := r.updates(src, dst, after)
	opts := rpc.ABCIQueryOptions{Height: int64(h.RevisionHeight) - 1, Prove: true}
	q, e := src.node.ABCIQueryWithOptions(r.ctx, "/store/ibc/key", key, opts)
	check(e)
	v := q.Response
	require(v.Code == 0 && v.Height == opts.Height && bytes.Equal(v.Key, key) && len(v.Value) > 0, "missing %s at %d: %.250s", key, opts.Height, v.Log)
	proof, e := mt.ConvertProofs(v.ProofOps)
	check(e)
	check(proof.VerifyMembership(mt.GetSDKSpecs(), mt.NewMerkleRoot(root), mt.NewMerklePath("ibc", string(key)), v.Value))
	raw, e := proof.Marshal()
	check(e)
	return msgs, h, raw, v.Value
}

func (r run) connectionProof(src, dst *side, after int64, state cn.State) ([]sdk.Msg, cl.Height, []byte, cn.ConnectionEnd) {
	msgs, h, p, v := r.membership(src, dst, after, host.ConnectionKey(src.conn))
	var x cn.ConnectionEnd
	check(x.Unmarshal(v))
	require(x.State == state && x.ClientId == src.client && x.Counterparty.ClientId == dst.client && x.Counterparty.ConnectionId == dst.conn && x.DelayPeriod == 0 && len(x.Versions) > 0 && string(x.Counterparty.Prefix.KeyPrefix) == "ibc", "unexpected connection %s on %s", src.conn, src.Chain)
	return msgs, h, p, x
}

func (r run) connections(a, b *side) {
	prefix := mt.NewMerklePrefix([]byte("ibc"))
	init := r.sendStep("03-conn-init", a, func() []sdk.Msg {
		return []sdk.Msg{cn.NewMsgConnectionOpenInit(a.client, b.client, prefix, nil, 0, a.Address)}
	})
	a.conn = init.attr("connection_open_init", "connection_id")
	tr := r.sendStep("04-conn-try", b, func() []sdk.Msg {
		msgs, h, p, x := r.connectionProof(a, b, init.Height, cn.INIT)
		return append(msgs, &cn.MsgConnectionOpenTry{ClientId: b.client, Counterparty: cn.NewCounterparty(a.client, a.conn, prefix), CounterpartyVersions: x.Versions, ProofInit: p, ProofHeight: h, Signer: b.Address})
	})
	b.conn = tr.attr("connection_open_try", "connection_id")
	ack := r.sendStep("05-conn-ack", a, func() []sdk.Msg {
		msgs, h, p, x := r.connectionProof(b, a, tr.Height, cn.TRYOPEN)
		return append(msgs, &cn.MsgConnectionOpenAck{ConnectionId: a.conn, CounterpartyConnectionId: b.conn, ProofTry: p, ProofHeight: h, Version: x.Versions[0], Signer: a.Address})
	})
	r.sendStep("06-conn-confirm", b, func() []sdk.Msg {
		msgs, h, p, _ := r.connectionProof(a, b, ack.Height, cn.OPEN)
		return append(msgs, cn.NewMsgConnectionOpenConfirm(b.conn, p, h, b.Address))
	})
}

func (r run) channelProof(src, dst *side, after int64, state ch.State) ([]sdk.Msg, cl.Height, []byte) {
	msgs, h, p, v := r.membership(src, dst, after, host.ChannelKey(port, src.channel))
	var x ch.Channel
	check(x.Unmarshal(v))
	require(x.State == state && x.Ordering == ch.UNORDERED && x.Version == version && len(x.ConnectionHops) == 1 && x.ConnectionHops[0] == src.conn && x.Counterparty.PortId == port && x.Counterparty.ChannelId == dst.channel, "unexpected channel %s on %s", src.channel, src.Chain)
	return msgs, h, p
}

func (r run) channels(a, b *side) {
	init := r.sendStep("07-channel-init", a, func() []sdk.Msg {
		return []sdk.Msg{ch.NewMsgChannelOpenInit(port, version, ch.UNORDERED, []string{a.conn}, port, a.Address)}
	})
	a.channel = init.attr("channel_open_init", "channel_id")
	tr := r.sendStep("08-channel-try", b, func() []sdk.Msg {
		msgs, h, p := r.channelProof(a, b, init.Height, ch.INIT)
		return append(msgs, ch.NewMsgChannelOpenTry(port, version, ch.UNORDERED, []string{b.conn}, port, a.channel, version, p, h, b.Address))
	})
	b.channel = tr.attr("channel_open_try", "channel_id")
	ack := r.sendStep("09-channel-ack", a, func() []sdk.Msg {
		msgs, h, p := r.channelProof(b, a, tr.Height, ch.TRYOPEN)
		return append(msgs, ch.NewMsgChannelOpenAck(port, a.channel, b.channel, version, p, h, a.Address))
	})
	r.sendStep("10-channel-confirm", b, func() []sdk.Msg {
		msgs, h, p := r.channelProof(a, b, ack.Height, ch.OPEN)
		return append(msgs, ch.NewMsgChannelOpenConfirm(port, b.channel, p, h, b.Address))
	})
}
