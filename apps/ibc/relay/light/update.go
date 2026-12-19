// Package light builds ICS-07 updates against the consensus state already
// accepted by the target chain. The target RPC is the trusted local node.
// Source signatures, validator hashes and trust overlap are verified locally.
package light

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	cmbytes "github.com/cometbft/cometbft/libs/bytes"
	cmlight "github.com/cometbft/cometbft/light"
	rpcclient "github.com/cometbft/cometbft/rpc/client"
	ctypes "github.com/cometbft/cometbft/rpc/core/types"
	cmtypes "github.com/cometbft/cometbft/types"
	codectypes "github.com/cosmos/cosmos-sdk/codec/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	clienttypes "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	host "github.com/cosmos/ibc-go/v8/modules/core/24-host"
	"github.com/cosmos/ibc-go/v8/modules/core/exported"
	tm "github.com/cosmos/ibc-go/v8/modules/light-clients/07-tendermint"
)

type RPC interface {
	Commit(context.Context, *int64) (*ctypes.ResultCommit, error)
	Validators(context.Context, *int64, *int, *int) (*ctypes.ResultValidators, error)
	ABCIQueryWithOptions(context.Context, string, cmbytes.HexBytes, rpcclient.ABCIQueryOptions) (*ctypes.ResultABCIQuery, error)
}

// Update returns the ordered updates to prepend to a packet transaction and
// the root to verify its proof against. An existing root needs no update.
// Re-plan at a newer height if a target client advanced past a skipped height.
func Update(ctx context.Context, source, target RPC, sourceChain, targetChain, clientID string, height clienttypes.Height, signer string) ([]sdk.Msg, []byte, error) {
	msgs, root, _, err := UpdateWithTime(ctx, source, target, sourceChain, targetChain, clientID, height, signer)
	return msgs, root, err
}

// UpdateWithTime also returns the verified timestamp of the proof height,
// for checking timeout conditions against the same root.
func UpdateWithTime(ctx context.Context, source, target RPC, sourceChain, targetChain, clientID string, height clienttypes.Height, signer string) ([]sdk.Msg, []byte, time.Time, error) {
	typ, _, err := clienttypes.ParseClientIdentifier(clientID)
	if err != nil || typ != exported.Tendermint || sourceChain == "" || targetChain == "" || sourceChain == targetChain || signer == "" {
		return nil, nil, time.Time{}, errors.New("invalid Tendermint client, chain pair or signer")
	}
	if height.RevisionHeight < 2 || height.RevisionHeight > math.MaxInt64 || height.RevisionNumber != clienttypes.ParseChainID(sourceChain) {
		return nil, nil, time.Time{}, errors.New("invalid source proof height or revision")
	}
	tip, err := commit(ctx, target, targetChain, nil)
	if err != nil {
		return nil, nil, time.Time{}, fmt.Errorf("target tip: %w", err)
	}
	var cs tm.ClientState
	if err := read(ctx, target, tip.Height, host.FullClientStateKey(clientID), "/ibc.lightclients.tendermint.v1.ClientState", &cs); err != nil {
		return nil, nil, time.Time{}, fmt.Errorf("read target client %s: %w", clientID, err)
	}
	if err := cs.Validate(); err != nil {
		return nil, nil, time.Time{}, fmt.Errorf("invalid target client: %w", err)
	}
	if cs.ChainId != sourceChain || !cs.FrozenHeight.IsZero() || cs.LatestHeight.RevisionHeight > math.MaxInt64 {
		return nil, nil, time.Time{}, errors.New("target client frozen, incompatible or tracking a different chain")
	}
	load := func(h clienttypes.Height) (*tm.ConsensusState, error) {
		var state tm.ConsensusState
		if err := read(ctx, target, tip.Height, host.FullConsensusStateKey(clientID, h), "/ibc.lightclients.tendermint.v1.ConsensusState", &state); err != nil {
			return nil, fmt.Errorf("read target consensus state %s at %s: %w", clientID, h, err)
		}
		if err := state.ValidateBasic(); err != nil {
			return nil, err
		}
		if len(state.NextValidatorsHash) != 32 || len(state.Root.Hash) != 32 {
			return nil, errors.New("malformed consensus root or validator hash")
		}
		if cs.IsExpired(state.Timestamp, tip.Time) {
			return nil, fmt.Errorf("expired consensus state at %s", h)
		}
		return &state, nil
	}
	trusted, err := load(cs.LatestHeight)
	if err != nil {
		return nil, nil, time.Time{}, err
	}
	if height.LTE(cs.LatestHeight) {
		if height.LT(cs.LatestHeight) {
			trusted, err = load(height)
			if err != nil {
				return nil, nil, time.Time{}, err
			}
		}
		return nil, trusted.Root.Hash, trusted.Timestamp, nil
	}
	b := builder{ctx: ctx, rpc: source, cs: &cs, now: tip.Time, id: clientID, signer: signer}
	next, err := b.advance(cs.LatestHeight, trusted, height)
	if err != nil {
		return nil, nil, time.Time{}, err
	}
	return b.messages, next.Root.Hash, next.Timestamp, nil
}

func read(ctx context.Context, rpc RPC, height int64, key []byte, url string, out interface{ Unmarshal([]byte) error }) error {
	res, err := rpc.ABCIQueryWithOptions(ctx, "/store/ibc/key", key, rpcclient.ABCIQueryOptions{Height: height})
	if err != nil {
		return err
	}
	if res == nil {
		return errors.New("missing ABCI response")
	}
	r := res.Response
	if r.Code != 0 || r.Height != height || !bytes.Equal(key, r.Key) || len(r.Value) == 0 {
		return fmt.Errorf("unavailable or mismatched ABCI state at %d (code %d)", height, r.Code)
	}
	var a codectypes.Any
	if err := a.Unmarshal(r.Value); err != nil {
		return err
	}
	if a.TypeUrl != url || len(a.Value) == 0 {
		return fmt.Errorf("expected populated %s", url)
	}
	return out.Unmarshal(a.Value)
}

func commit(ctx context.Context, rpc RPC, chain string, height *int64) (*cmtypes.SignedHeader, error) {
	res, err := rpc.Commit(ctx, height)
	if err != nil {
		return nil, err
	}
	if res == nil {
		return nil, errors.New("missing signed header")
	}
	h := &res.SignedHeader
	if err := h.ValidateBasic(chain); err != nil {
		return nil, err
	}
	if height != nil && h.Height != *height {
		return nil, errors.New("unexpected commit height")
	}
	if h.Time.Unix() <= 0 || len(h.AppHash) != 32 || len(h.NextValidatorsHash) != 32 {
		return nil, errors.New("invalid commit time or root")
	}
	return h, nil
}

type builder struct {
	ctx        context.Context
	rpc        RPC
	cs         *tm.ClientState
	now        time.Time
	id, signer string
	messages   []sdk.Msg
	attempts   int
}

// Only insufficient overlap warrants bisection. Never work around a bad
// signature, expired trust or hash mismatch by changing the trust anchor.
func (b *builder) advance(from clienttypes.Height, state *tm.ConsensusState, to clienttypes.Height) (*tm.ConsensusState, error) {
	b.attempts++
	if b.attempts > 7 || len(b.messages) >= 4 {
		return nil, errors.New("client needs more than a bounded update batch")
	}
	h := int64(to.RevisionHeight)
	head, err := commit(b.ctx, b.rpc, b.cs.ChainId, &h)
	if err != nil {
		return nil, fmt.Errorf("source commit %d: %w", h, err)
	}
	trustedHeight := int64(from.RevisionHeight)
	trustedVals, err := Validators(b.ctx, b.rpc, trustedHeight+1, state.NextValidatorsHash)
	if err != nil {
		return nil, fmt.Errorf("trusted validator set at %d: %w", trustedHeight+1, err)
	}
	vals := trustedVals
	if trustedHeight+1 != h {
		vals, err = Validators(b.ctx, b.rpc, h, head.ValidatorsHash)
		if err != nil {
			return nil, fmt.Errorf("validator set at %d: %w", h, err)
		}
	}
	base := &cmtypes.SignedHeader{Header: &cmtypes.Header{ChainID: b.cs.ChainId, Height: trustedHeight, Time: state.Timestamp, NextValidatorsHash: state.NextValidatorsHash}}
	err = cmlight.Verify(base, trustedVals, head, vals, b.cs.TrustingPeriod, b.now, b.cs.MaxClockDrift, b.cs.TrustLevel.ToTendermint())
	if err != nil {
		var overlap cmlight.ErrNewValSetCantBeTrusted
		if !errors.As(err, &overlap) || h-trustedHeight < 2 {
			return nil, fmt.Errorf("verify source header %d: %w", h, err)
		}
		mid := clienttypes.NewHeight(to.RevisionNumber, uint64(trustedHeight+(h-trustedHeight)/2))
		interim, err := b.advance(from, state, mid)
		if err != nil {
			return nil, err
		}
		return b.advance(mid, interim, to)
	}
	tv, err := trustedVals.ToProto()
	if err != nil {
		return nil, err
	}
	v, err := vals.ToProto()
	if err != nil {
		return nil, err
	}
	header := &tm.Header{SignedHeader: head.ToProto(), ValidatorSet: v, TrustedHeight: from, TrustedValidators: tv}
	if err := header.ValidateBasic(); err != nil {
		return nil, err
	}
	msg, err := clienttypes.NewMsgUpdateClient(b.id, header, b.signer)
	if err != nil {
		return nil, err
	}
	b.messages = append(b.messages, msg)
	return header.ConsensusState(), nil
}

// Validators reads and hashes every validator page against a committed hash.
func fetchValidators(ctx context.Context, rpc RPC, h int64, hash []byte) (*cmtypes.ValidatorSet, error) {
	const maxValidators = 10000
	count, limit := 0, 100
	var vals []*cmtypes.Validator
	for page := 1; ; page++ {
		res, err := rpc.Validators(ctx, &h, &page, &limit)
		if err != nil {
			return nil, err
		}
		if res == nil || res.BlockHeight != h || res.Total < 1 || res.Total > maxValidators || (page > 1 && count != res.Total) ||
			len(res.Validators) == 0 || len(res.Validators) > limit || len(vals)+len(res.Validators) > res.Total {
			return nil, errors.New("invalid validator page")
		}
		count = res.Total
		for _, v := range res.Validators {
			if v == nil || v.VotingPower <= 0 || v.VotingPower > cmtypes.MaxTotalVotingPower {
				return nil, errors.New("invalid validator power")
			}
		}
		vals = append(vals, res.Validators...)
		if len(vals) == count {
			break
		}
	}
	set, err := cmtypes.ValidatorSetFromExistingValidators(vals)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(hash, set.Hash()) {
		return nil, errors.New("validator hash mismatch")
	}
	return set, nil
}
