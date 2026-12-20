package tx

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"

	cb "github.com/cometbft/cometbft/libs/bytes"
	"github.com/cometbft/cometbft/rpc/client"
	core "github.com/cometbft/cometbft/rpc/core/types"
	codec "github.com/cosmos/cosmos-sdk/codec/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	txtypes "github.com/cosmos/cosmos-sdk/types/tx"
	cl "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	ch "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	secp "github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/decred/dcrd/dcrec/secp256k1/v4/ecdsa"
	"github.com/stretchr/testify/require"
)

func blockMessages(addr string) []sdk.Msg {
	p := ch.Packet{Sequence: 1, SourcePort: "transfer", DestinationPort: "transfer", SourceChannel: "channel-16", DestinationChannel: "channel-3", TimeoutTimestamp: 55, Data: []byte("data")}
	h := cl.NewHeight(4, 100)
	recv := &ch.MsgRecvPacket{Packet: p, Signer: addr, ProofHeight: h, ProofCommitment: []byte("proof")}
	p.SourceChannel, p.DestinationChannel = p.DestinationChannel, p.SourceChannel
	ack := &ch.MsgAcknowledgement{Packet: p, Signer: addr, ProofHeight: h, ProofAcked: []byte("proof"), Acknowledgement: []byte("ack")}
	return []sdk.Msg{&cl.MsgUpdateClient{Signer: addr, ClientId: "07-tendermint-4", ClientMessage: &codec.Any{TypeUrl: "/ibc.lightclients.tendermint.v1.Header"}}, recv, ack}
}

func TestRejectMixedBatches(t *testing.T) {
	for name, change := range map[string]func([]sdk.Msg){
		"duplicate":           func(m []sdk.Msg) { m[2] = m[1] },
		"update after packet": func(m []sdk.Msg) { m[2] = m[0] },
		"different proof":     func(m []sdk.Msg) { m[2].(*ch.MsgAcknowledgement).ProofHeight.RevisionHeight++ },
		"different path":      func(m []sdk.Msg) { m[1].(*ch.MsgRecvPacket).Packet.SourceChannel = "channel-90" },
		"different signer":    func(m []sdk.Msg) { m[1].(*ch.MsgRecvPacket).Signer = "someone" },
		"timeout":             func(m []sdk.Msg) { m[2] = &ch.MsgTimeout{Signer: "signer"} },
		"missing proof":       func(m []sdk.Msg) { m[1].(*ch.MsgRecvPacket).ProofCommitment = nil },
	} {
		t.Run(name, func(t *testing.T) {
			m := blockMessages("signer")
			_, err := packBatch(m, "signer", 1)
			require.Error(t, err)
			change(m)
			_, err = packBatch(m, "signer", 2)
			require.Error(t, err)
		})
	}
}

type blockRPC struct {
	*fixture
	noop bool
}

func (f *blockRPC) ABCIQueryWithOptions(ctx context.Context, path string, data cb.HexBytes, opt client.ABCIQueryOptions) (*core.ResultABCIQuery, error) {
	if path != simulatePath {
		return f.fixture.ABCIQueryWithOptions(ctx, path, data, opt)
	}
	f.simulations++
	var req txtypes.SimulateRequest
	var raw txtypes.TxRaw
	var b txtypes.TxBody
	require.NoError(f.t, req.Unmarshal(data))
	require.NoError(f.t, raw.Unmarshal(req.TxBytes))
	require.NoError(f.t, b.Unmarshal(raw.BodyBytes))
	require.Len(f.t, b.Messages, 3)
	first := ch.SUCCESS
	if f.noop && f.simulations == 2 {
		first = ch.NOOP
	}
	recv, err := codec.NewAnyWithValue(&ch.MsgRecvPacketResponse{Result: first})
	require.NoError(f.t, err)
	ack, err := codec.NewAnyWithValue(&ch.MsgAcknowledgementResponse{Result: ch.SUCCESS})
	require.NoError(f.t, err)
	resp := &txtypes.SimulateResponse{GasInfo: &sdk.GasInfo{GasUsed: 100000}, Result: &sdk.Result{MsgResponses: []*codec.Any{{TypeUrl: updateURL + "Response"}, recv, ack}}}
	out := new(core.ResultABCIQuery)
	out.Response.Value, err = resp.Marshal()
	require.NoError(f.t, err)
	f.doc, err = (&txtypes.SignDoc{BodyBytes: raw.BodyBytes, AuthInfoBytes: raw.AuthInfoBytes, ChainId: f.cfg.ChainID, AccountNumber: 42}).Marshal()
	require.NoError(f.t, err)
	return out, nil
}

func TestBlockBroadcast(t *testing.T) {
	for _, scenario := range []string{"ok", "noop", "disk", "fee"} {
		t.Run(scenario, func(t *testing.T) {
			f := &blockRPC{newFixture(t, "phoenix-1"), scenario == "noop"}
			f.cfg.BatchSize = 2
			f.cfg.Broadcast = true
			f.cfg.Signer = filepath.Join(t.TempDir(), "signer")
			if scenario == "fee" {
				f.cfg.MaxFee = "1uluna"
			}
			require.NoError(t, os.WriteFile(f.cfg.Signer, []byte("#!/bin/sh\ncat >/dev/null\ncat \"$0.sig\"\n"), 0700))
			reserved, signed := 0, 0
			res, err := SubmitBlock(t.Context(), f, f.cfg, blockMessages(f.cfg.Address), func(r Result) error {
				reserved++
				require.Equal(t, 2, f.simulations)
				require.Equal(t, uint64(125000), r.GasLimit)
				digest := sha256.Sum256(f.doc)
				sig := ecdsa.SignCompact(secp.PrivKeyFromBytes([]byte{1}), digest[:], false)[1:]
				return os.WriteFile(f.cfg.Signer+".sig", sig, 0600)
			}, func(r Result) error {
				signed++
				require.Zero(t, f.broadcasts)
				require.Len(t, r.Hash, 64)
				if scenario == "disk" {
					return errors.New("disk failure")
				}
				return nil
			})
			if scenario == "ok" {
				require.NoError(t, err)
				require.True(t, res.Broadcast)
				require.Equal(t, 1, f.broadcasts)
			} else {
				require.Error(t, err)
				require.Zero(t, f.broadcasts)
			}
			if scenario == "fee" || scenario == "noop" {
				require.Zero(t, reserved)
				require.Zero(t, signed)
			} else {
				require.Equal(t, 1, reserved)
				require.Equal(t, 1, signed)
			}
		})
	}
}
