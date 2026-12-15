package main

import (
	"context"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	codec "github.com/cosmos/cosmos-sdk/codec/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	txtypes "github.com/cosmos/cosmos-sdk/types/tx"
	cl "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	ch "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	"testing"
	"time"
)

func TestFeePolicy(t *testing.T) {
	for _, id := range []string{p, h, o} {
		for _, r := range lanes(id) {
			msg := &cl.MsgUpdateClient{ClientId: r.a.client, Signer: "local", ClientMessage: &codec.Any{TypeUrl: "/ibc.lightclients.tendermint.v1.Header"}}
			sign := func(m sdk.Msg, fee int64) bool {
				a, e := codec.NewAnyWithValue(m)
				if e != nil {
					t.Fatal(e)
				}
				body, _ := (&txtypes.TxBody{Messages: []*codec.Any{a}, TimeoutHeight: 100}).Marshal()
				auth, _ := (&txtypes.AuthInfo{SignerInfos: []*txtypes.SignerInfo{{}}, Fee: &txtypes.Fee{GasLimit: 200000, Amount: sdk.NewCoins(sdk.NewInt64Coin(networks[id].denom, fee))}}).Marshal()
				raw, _ := (&txtypes.SignDoc{ChainId: id, AuthInfoBytes: auth, BodyBytes: body}).Marshal()
				return allowed(raw, id, "local")
			}
			if !sign(msg, 10000) || sign(msg, 1000000) {
				t.Fatal("fee policy")
			}
			msg.ClientId = "07-tendermint-0"
			if sign(msg, 10000) {
				t.Fatal("unexpected client")
			}
			packet := &ch.MsgRecvPacket{Signer: "local", Packet: ch.Packet{SourcePort: "transfer", DestinationPort: "transfer", SourceChannel: r.b.channel, DestinationChannel: r.a.channel}}
			if !sign(packet, 5000) {
				t.Fatal("packet rejected")
			}
			packet.Packet.SourceChannel = "channel-0"
			if sign(packet, 5000) || sign(&ch.MsgChannelOpenConfirm{Signer: "local"}, 5000) {
				t.Fatal("wrong action")
			}
		}
	}
}

func TestVerifiedCallback(t *testing.T) {
	n := &node{}
	wake := make(chan ibc.Event, 1)
	n.notify(ibc.Snapshot{Blocks: []ibc.Clock{{Height: 100}}, Events: []ibc.Event{{Height: 99, Kind: ibc.Send}, {Height: 100, Kind: ibc.WriteAck}}}, wake)
	if !n.fresh() || len(wake) != 1 || (<-wake).Kind != ibc.WriteAck {
		t.Fatal("event dispatch")
	}
	n.last = time.Now().Add(-2 * time.Minute)
	if n.fresh() {
		t.Fatal("stale")
	}
}

func TestMissingSignerJournalFailsClosed(t *testing.T) {
	n := &node{dir: t.TempDir()}
	if e := save(n.file("pending"), journal{ID: "old", Address: "wrong"}); e != nil {
		t.Fatal(e)
	}
	if n.settle(context.Background()) == nil {
		t.Fatal("wrong journal accepted")
	}
}
