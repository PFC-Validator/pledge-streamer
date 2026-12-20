package tx

import (
	"context"
	"errors"

	codec "github.com/cosmos/cosmos-sdk/codec/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	cl "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	ch "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
)

const MaxBatch = 16
const updateURL = "/ibc.core.client.v1.MsgUpdateClient"

// PacketStart validates the common envelope before route-specific signer
// checks. A batch has one client-update prefix and one unordered ICS20 path.
// This check cannot infer event block membership from a SignDoc.
func PacketStart(msgs []*codec.Any, limit int) (int, error) {
	deny := errors.New("invalid relay batch")
	if len(msgs) == 0 || len(msgs) > 32 || limit < 0 || limit > MaxBatch {
		return 0, deny
	}
	first := 0
	for first < len(msgs) && msgs[first] != nil && msgs[first].TypeUrl == updateURL {
		first++
	}
	n := len(msgs) - first
	if n == 0 || n > max(1, limit) || msgs[first] == nil {
		return 0, deny
	}
	if n == 1 {
		return first, nil
	}
	var here, there, signer, client string
	var height cl.Height
	type identity struct {
		recv bool
		seq  uint64
	}
	seen := map[identity]bool{}
	for i, a := range msgs[first:] {
		if a == nil {
			return 0, deny
		}
		var p ch.Packet
		var h cl.Height
		var addr, local, peer string
		recv := false
		switch a.TypeUrl {
		case "/ibc.core.channel.v1.MsgRecvPacket":
			var m ch.MsgRecvPacket
			if m.Unmarshal(a.Value) != nil || len(m.ProofCommitment) == 0 {
				return 0, deny
			}
			p, h, addr, recv = m.Packet, m.ProofHeight, m.Signer, true
			local, peer = p.DestinationChannel, p.SourceChannel
		case "/ibc.core.channel.v1.MsgAcknowledgement":
			var m ch.MsgAcknowledgement
			if m.Unmarshal(a.Value) != nil || len(m.ProofAcked) == 0 || len(m.Acknowledgement) == 0 {
				return 0, deny
			}
			p, h, addr = m.Packet, m.ProofHeight, m.Signer
			local, peer = p.SourceChannel, p.DestinationChannel
		default:
			return 0, deny // timeouts retain their own reservation and retry lifecycle
		}
		if i == 0 {
			here, there, signer, height = local, peer, addr, h
		}
		key := identity{recv, p.Sequence}
		if p.ValidateBasic() != nil || p.SourcePort != "transfer" || p.DestinationPort != "transfer" || here != local || there != peer || signer == "" || signer != addr || height != h || h.RevisionHeight < 3 || seen[key] {
			return 0, deny
		}
		seen[key] = true
	}
	for i, a := range msgs[:first] {
		var m cl.MsgUpdateClient
		if m.Unmarshal(a.Value) != nil || m.Signer != signer || m.ClientId == "" || (i > 0 && m.ClientId != client) {
			return 0, deny
		}
		client = m.ClientId
	}
	return first, nil
}

func packBatch(msgs []sdk.Msg, address string, limit int) ([]*codec.Any, error) {
	if len(msgs) == 0 || len(msgs) > 32 {
		return nil, errors.New("invalid message count")
	}
	// Preserve the single-packet validation used by maintenance and probes.
	first := 0
	for first < len(msgs) {
		if _, ok := msgs[first].(*cl.MsgUpdateClient); !ok {
			break
		}
		first++
	}
	if len(msgs)-first < 2 {
		return nil, errors.New("expected multiple packets")
	}
	packed, err := pack(msgs[:first+1], address)
	if err != nil {
		return nil, err
	}
	for _, msg := range msgs[first+1:] {
		next, err := pack([]sdk.Msg{msg}, address)
		if err != nil {
			return nil, err
		}
		packed = append(packed, next[0])
	}
	if _, err := PacketStart(packed, limit); err != nil {
		return nil, err
	}
	return packed, nil
}

// SubmitBlock reserves the account before signing and records the exact
// signed hash before handing any bytes to the network. Both hooks are
// mandatory for live batches. Single-packet callers retain their own API.
func SubmitBlock(ctx context.Context, rpc RPC, cfg Config, msgs []sdk.Msg, reserve, signed func(Result) error) (Result, error) {
	if err := cfg.Validate(); err != nil {
		return Result{}, err
	}
	if !cfg.Broadcast {
		reserve = nil
		signed = nil
	}
	if cfg.Broadcast && (reserve == nil || signed == nil) {
		return Result{}, errors.New("batch requires durable reservation and hash")
	}
	packed, err := packBatch(msgs, cfg.Address, cfg.BatchSize)
	if err != nil {
		return Result{}, err
	}
	return submitPacked(ctx, rpc, cfg, networks[cfg.ChainID], packed, reserve, signed)
}
