package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/proof"
	sdk "github.com/cosmos/cosmos-sdk/types"
	bank "github.com/cosmos/cosmos-sdk/x/bank/types"
	tr "github.com/cosmos/ibc-go/v8/modules/apps/transfer/types"
	cl "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	ch "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
)

const amount = 1000

func voucher(channel, denom string) string {
	return fmt.Sprintf("ibc/%X", sha256.Sum256([]byte(port+"/"+channel+"/"+denom)))
}

func (x receipt) raw(evt, key string) []byte {
	if h := x.Events[evt][key+"_hex"]; h != "" {
		v, e := hex.DecodeString(h)
		check(e)
		return v
	}
	return []byte(x.attr(evt, key))
}

func (x receipt) packet(src, dst *side) ch.Packet {
	const evt = "send_packet"
	seq, e := strconv.ParseUint(x.attr(evt, "packet_sequence"), 10, 64)
	check(e)
	ts, e := strconv.ParseUint(x.attr(evt, "packet_timeout_timestamp"), 10, 64)
	check(e)
	h := x.Events[evt]["packet_timeout_height"]
	require(h == "" || h == "0-0", "unexpected timeout height")
	p := ch.NewPacket(x.raw(evt, "packet_data"), seq, x.attr(evt, "packet_src_port"), x.attr(evt, "packet_src_channel"), x.attr(evt, "packet_dst_port"), x.attr(evt, "packet_dst_channel"), cl.ZeroHeight(), ts)
	check(p.ValidateBasic())
	require(p.SourceChannel == src.channel && p.DestinationChannel == dst.channel && p.SourcePort == port && p.DestinationPort == port, "unexpected packet path")
	var data tr.FungibleTokenPacketData
	check(json.Unmarshal(p.Data, &data))
	denom := src.Denom
	if src.Chain != testnets["pledge-2"].Chain {
		denom = port + "/" + src.channel + "/" + dst.Denom
	}
	require(data.Sender == src.Address && data.Receiver == dst.Address && data.Amount == strconv.Itoa(amount) && data.Denom == denom && data.Memo == "", "unexpected transfer data")
	return p
}

func (r run) verifyBalance(n *side, denom string, want int64) {
	req := bank.QueryBalanceRequest{Address: n.Address, Denom: denom}
	b, e := req.Marshal()
	check(e)
	q, e := n.node.ABCIQuery(r.ctx, "/cosmos.bank.v1beta1.Query/Balance", b)
	check(e)
	require(q.Response.Code == 0, "bank query failed: %.250s", q.Response.Log)
	var res bank.QueryBalanceResponse
	check(res.Unmarshal(q.Response.Value))
	require(res.Balance != nil && res.Balance.IsEqual(sdk.NewInt64Coin(denom, want)), "expected %d%s at %s, got %v", want, denom, n.Chain, res.Balance)
	fmt.Printf("%s at %d balance %s\n", n.Chain, q.Response.Height, res.Balance)
}

func (x receipt) matchPacket(evt string, p ch.Packet) {
	require(x.attr(evt, "packet_sequence") == strconv.FormatUint(p.Sequence, 10) &&
		x.attr(evt, "packet_src_port") == p.SourcePort && x.attr(evt, "packet_dst_port") == p.DestinationPort &&
		x.attr(evt, "packet_src_channel") == p.SourceChannel && x.attr(evt, "packet_dst_channel") == p.DestinationChannel &&
		x.attr(evt, "packet_timeout_timestamp") == strconv.FormatUint(p.TimeoutTimestamp, 10), "mismatched packet for %s", evt)
	if evt != "acknowledge_packet" {
		require(bytes.Equal(x.raw(evt, "packet_data"), p.Data), "mismatched packet payload for %s", evt)
	}
}

func (r run) leg(src, dst *side, denom string, first int) {
	send := r.sendStep(fmt.Sprintf("%02d-send", first), src, func() []sdk.Msg {
		r.channelProof(src, dst, 0, ch.OPEN)
		r.channelProof(dst, src, 0, ch.OPEN)
		if first == 14 {
			r.verifyBalance(src, denom, amount)
		}
		return []sdk.Msg{tr.NewMsgTransfer(port, src.channel, sdk.NewInt64Coin(denom, amount), src.Address, dst.Address, cl.ZeroHeight(), uint64(time.Now().Add(40*time.Minute).UnixNano()), "")}
	})
	p := send.packet(src, dst)
	recv := r.sendStep(fmt.Sprintf("%02d-recv", first+1), dst, func() []sdk.Msg {
		msgs, h, root := r.updates(src, dst, send.Height)
		m, e := proof.Build(r.ctx, src.node, "recv", p, nil, h, root, dst.Address)
		check(e)
		return append(msgs, m)
	})
	recv.matchPacket("recv_packet", p)
	recv.matchPacket("write_acknowledgement", p)
	ack := recv.raw("write_acknowledgement", "packet_ack")
	done := r.sendStep(fmt.Sprintf("%02d-ack", first+2), src, func() []sdk.Msg {
		msgs, h, root := r.updates(dst, src, recv.Height)
		m, e := proof.Build(r.ctx, dst.node, "ack", p, ack, h, root, src.Address)
		check(e)
		return append(msgs, m)
	})
	done.matchPacket("acknowledge_packet", p)
	var a struct {
		Result []byte
		Error  string
	}
	check(json.Unmarshal(ack, &a))
	require(a.Error == "" && bytes.Equal(a.Result, []byte{1}), "unsuccessful ICS-20 ACK: %.250s", ack)
	fmt.Printf("acknowledged %s/%s -> %s/%s sequence %d\n", src.Chain, src.channel, dst.Chain, dst.channel, p.Sequence)
}

func (r run) roundtrip(a, b *side) {
	d := voucher(b.channel, a.Denom)
	r.leg(a, b, a.Denom, 11)
	r.leg(b, a, d, 14)
	r.verifyBalance(b, d, 0)
}
