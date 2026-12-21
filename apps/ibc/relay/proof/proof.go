// Package proof creates classic IBC packet messages from verified Cosmos SDK store proofs.
package proof

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	cmtbytes "github.com/cometbft/cometbft/libs/bytes"
	rpcclient "github.com/cometbft/cometbft/rpc/client"
	ctypes "github.com/cometbft/cometbft/rpc/core/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	clienttypes "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	channeltypes "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	commitmenttypes "github.com/cosmos/ibc-go/v8/modules/core/23-commitment/types"
	host "github.com/cosmos/ibc-go/v8/modules/core/24-host"
)

// Querier is the proof-bearing ABCI subset of a CometBFT client.
type Querier interface {
	ABCIQueryWithOptions(context.Context, string, cmtbytes.HexBytes, rpcclient.ABCIQueryOptions) (*ctypes.ResultABCIQuery, error)
}

// Build expects a validated header and its app hash from the packet source
// for recv, or from the destination for ack and timeout. The caller checks
// UNORDERED channel state and timeout eligibility against the header time.
// A missing receipt alone never establishes expiry.
func Build(ctx context.Context, rpc Querier, kind string, packet channeltypes.Packet, ack []byte, height clienttypes.Height, root []byte, signer string) (sdk.Msg, error) {
	return BuildForRoute(ctx, rpc, kind, packet, ack, height, root, signer, ibc.End{Channel: packet.SourceChannel}, ibc.End{Channel: packet.DestinationChannel})
}

func onRoute(p channeltypes.Packet, src, dst ibc.End) bool {
	return src.ValidPort() && dst.ValidPort() && p.SourceChannel == src.Channel && p.SourcePort == src.PortID() && p.DestinationChannel == dst.Channel && p.DestinationPort == dst.PortID()
}

// BuildForRoute binds the original packet to both configured ends. A proof
// of the source commitment alone cannot authenticate the destination port.
// The caller authenticates both chains and their unordered channel state.
func BuildForRoute(ctx context.Context, rpc Querier, kind string, packet channeltypes.Packet, ack []byte, height clienttypes.Height, root []byte, signer string, src, dst ibc.End) (sdk.Msg, error) {
	if rpc == nil || height.RevisionHeight < 3 || height.RevisionHeight > math.MaxInt64 || len(root) != sha256.Size || signer == "" {
		return nil, errors.New("invalid proof request")
	}
	if !onRoute(packet, src, dst) {
		return nil, errors.New("packet does not match configured ports and channels")
	}
	if err := packet.ValidateBasic(); err != nil {
		return nil, fmt.Errorf("invalid packet: %w", err)
	}

	var key, value []byte
	switch kind {
	case "recv":
		key = host.PacketCommitmentKey(packet.SourcePort, packet.SourceChannel, packet.Sequence)
		// ICS-04 hashes the original bytes, no application codec is needed.
		value = channeltypes.CommitPacket(nil, packet)
	case "ack":
		if len(ack) == 0 {
			return nil, errors.New("missing acknowledgement bytes")
		}
		key = host.PacketAcknowledgementKey(packet.DestinationPort, packet.DestinationChannel, packet.Sequence)
		value = channeltypes.CommitAcknowledgement(ack)
	case "timeout":
		if packet.TimeoutTimestamp == 0 && height.LT(packet.TimeoutHeight) {
			return nil, errors.New("packet has not reached its timeout height")
		}
		key = host.PacketReceiptKey(packet.DestinationPort, packet.DestinationChannel, packet.Sequence)
	default:
		return nil, fmt.Errorf("unknown relay operation %q", kind)
	}

	// Header H commits to the post-state of block H-1. Cosmos SDK BaseApp
	// only supports proof queries above store height one.
	opts := rpcclient.ABCIQueryOptions{Height: int64(height.RevisionHeight) - 1, Prove: true}
	result, err := rpc.ABCIQueryWithOptions(ctx, "/store/ibc/key", key, opts)
	if err != nil {
		return nil, fmt.Errorf("query IBC state at %d: %w", opts.Height, err)
	}
	if result == nil || result.Response.Code != 0 {
		return nil, errors.New("IBC proof query failed")
	}
	r := result.Response
	if r.Height != opts.Height || !bytes.Equal(r.Key, key) || !bytes.Equal(r.Value, value) {
		return nil, fmt.Errorf("%s: IBC state does not match expected height, key or commitment", kind)
	}
	proof, err := commitmenttypes.ConvertProofs(r.ProofOps)
	if err != nil {
		return nil, fmt.Errorf("decode ICS-23 proof: %w", err)
	}
	path := commitmenttypes.NewMerklePath("ibc", string(key))
	appHash := commitmenttypes.NewMerkleRoot(root)
	specs := commitmenttypes.GetSDKSpecs()
	if kind == "timeout" {
		err = proof.VerifyNonMembership(specs, appHash, path)
	} else {
		err = proof.VerifyMembership(specs, appHash, path, value)
	}
	if err != nil {
		return nil, fmt.Errorf("verify %s ICS-23 proof: %w", kind, err)
	}
	data, err := proof.Marshal()
	if err != nil {
		return nil, fmt.Errorf("encode ICS-23 proof: %w", err)
	}
	switch kind {
	case "recv":
		return channeltypes.NewMsgRecvPacket(packet, data, height, signer), nil
	case "ack":
		return channeltypes.NewMsgAcknowledgement(packet, ack, data, height, signer), nil
	default:
		// For UNORDERED channels this field must be positive but is ignored.
		return channeltypes.NewMsgTimeout(packet, packet.Sequence, data, height, signer), nil
	}
}

// VerifyPacket checks the original bytes at the exact ICS-04 source path.
// Callers must separately authenticate the root and bind the counterparty,
// since the commitment value does not include destination port or channel.
func VerifyPacket(p channeltypes.Packet, root, encoded []byte) error {
	return VerifyPacketForRoute(p, root, encoded, ibc.End{Channel: p.SourceChannel}, ibc.End{Channel: p.DestinationChannel})
}

// VerifyPacketForRoute verifies membership for a specific packet route.
func VerifyPacketForRoute(p channeltypes.Packet, root, encoded []byte, src, dst ibc.End) error {
	if len(root) != sha256.Size || len(encoded) == 0 || len(encoded) > 128<<10 || !onRoute(p, src, dst) {
		return errors.New("invalid packet evidence")
	}
	if err := p.ValidateBasic(); err != nil {
		return err
	}
	var m commitmenttypes.MerkleProof
	if err := m.Unmarshal(encoded); err != nil {
		return err
	}
	k := host.PacketCommitmentKey(p.SourcePort, p.SourceChannel, p.Sequence)
	return m.VerifyMembership(commitmenttypes.GetSDKSpecs(), commitmenttypes.NewMerkleRoot(root), commitmenttypes.NewMerklePath("ibc", string(k)), channeltypes.CommitPacket(nil, p))
}
