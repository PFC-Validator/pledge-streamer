package light

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	abci "github.com/cometbft/cometbft/abci/types"
	cmbytes "github.com/cometbft/cometbft/libs/bytes"
	rpcclient "github.com/cometbft/cometbft/rpc/client"
	ctypes "github.com/cometbft/cometbft/rpc/core/types"
	cmtypes "github.com/cometbft/cometbft/types"
	"github.com/cometbft/cometbft/version"
	codectypes "github.com/cosmos/cosmos-sdk/codec/types"
	"github.com/cosmos/gogoproto/proto"
	clienttypes "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	commitmenttypes "github.com/cosmos/ibc-go/v8/modules/core/23-commitment/types"
	host "github.com/cosmos/ibc-go/v8/modules/core/24-host"
	tm "github.com/cosmos/ibc-go/v8/modules/light-clients/07-tendermint"
)

const clientID = "07-tendermint-3"

type node struct {
	tip     *ctypes.ResultCommit
	values  map[string][]byte
	vals    map[int64]*cmtypes.ValidatorSet
	commits map[int64]*ctypes.ResultCommit
}

func (n node) Commit(_ context.Context, h *int64) (*ctypes.ResultCommit, error) {
	if h == nil {
		return n.tip, nil
	}
	return n.commits[*h], nil
}
func (n node) Validators(_ context.Context, h *int64, page, limit *int) (*ctypes.ResultValidators, error) {
	v := n.vals[*h]
	if v == nil {
		return nil, errors.New("pruned validators")
	}
	lo := (*page - 1) * (*limit)
	hi := min(v.Size(), lo+*limit)
	return &ctypes.ResultValidators{BlockHeight: *h, Total: v.Size(), Count: hi - lo, Validators: v.Validators[lo:hi]}, nil
}
func (n node) ABCIQueryWithOptions(_ context.Context, path string, key cmbytes.HexBytes, opts rpcclient.ABCIQueryOptions) (*ctypes.ResultABCIQuery, error) {
	if path != "/store/ibc/key" || opts.Height != n.tip.Height {
		return nil, errors.New("wrong path or unpinned height")
	}
	return &ctypes.ResultABCIQuery{Response: abci.ResponseQuery{Height: opts.Height, Key: key, Value: n.values[string(key)]}}, nil
}
func (n node) put(t *testing.T, key []byte, state proto.Message) {
	a, err := codectypes.NewAnyWithValue(state)
	if err != nil {
		t.Fatal(err)
	}
	val, err := a.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	n.values[string(key)] = val
}

func signed(t *testing.T, chain string, height int64, at time.Time, set, next *cmtypes.ValidatorSet, pv cmtypes.PrivValidator) *ctypes.ResultCommit {
	h := &cmtypes.Header{ChainID: chain, Height: height, Time: at, AppHash: bytes.Repeat([]byte{byte(height)}, 32), ValidatorsHash: set.Hash(), NextValidatorsHash: next.Hash(), ProposerAddress: set.Proposer.Address}
	h.Version.Block = version.BlockProtocol
	c := &cmtypes.Commit{Height: height, BlockID: cmtypes.BlockID{Hash: h.Hash(), PartSetHeader: cmtypes.PartSetHeader{Total: 1, Hash: bytes.Repeat([]byte{1}, 32)}},
		Signatures: []cmtypes.CommitSig{{BlockIDFlag: cmtypes.BlockIDFlagCommit, ValidatorAddress: set.Proposer.Address, Timestamp: at}}}
	vote := c.GetVote(0).ToProto()
	if err := pv.SignVote(chain, vote); err != nil {
		t.Fatal(err)
	}
	c.Signatures[0].Signature = vote.Signature
	return &ctypes.ResultCommit{SignedHeader: cmtypes.SignedHeader{Header: h, Commit: c}}
}

func pair(t *testing.T) (node, node, *tm.ClientState, *tm.ConsensusState) {
	vals, priv := cmtypes.RandValidatorSet(1, 10)
	at := time.Unix(1797200000, 0).UTC()
	src := node{vals: map[int64]*cmtypes.ValidatorSet{11: vals, 12: vals}, commits: map[int64]*ctypes.ResultCommit{12: signed(t, "phoenix-1", 12, at, vals, vals, priv[0])}}
	dst := node{tip: signed(t, "osmosis-1", 100, at, vals, vals, priv[0]), values: make(map[string][]byte)}
	cs := tm.NewClientState("phoenix-1", tm.DefaultTrustLevel, time.Hour, 24*time.Hour, time.Minute, clienttypes.NewHeight(1, 10), commitmenttypes.GetSDKSpecs(), nil)
	state := tm.NewConsensusState(at.Add(-10*time.Second), commitmenttypes.NewMerkleRoot(bytes.Repeat([]byte{10}, 32)), vals.Hash())
	dst.put(t, host.FullClientStateKey(clientID), cs)
	dst.put(t, host.FullConsensusStateKey(clientID, cs.LatestHeight), state)
	return src, dst, cs, state
}

func TestUpdate(t *testing.T) {
	src, dst, cs, _ := pair(t)
	msgs, root, ts, err := UpdateWithTime(context.Background(), src, dst, "phoenix-1", "osmosis-1", clientID, clienttypes.NewHeight(1, 12), "signer")
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 || !bytes.Equal(root, src.commits[12].AppHash) || !ts.Equal(src.commits[12].Time) {
		t.Fatal("wrong update count or root")
	}
	m := msgs[0].(*clienttypes.MsgUpdateClient)
	var h tm.Header
	if m.Signer != "signer" || m.ClientId != clientID || h.Unmarshal(m.ClientMessage.Value) != nil || h.TrustedHeight != cs.LatestHeight || h.Header.Height != 12 {
		t.Fatal("wrong message")
	}
}
func TestExisting(t *testing.T) {
	_, dst, cs, state := pair(t)
	for _, h := range []clienttypes.Height{cs.LatestHeight, clienttypes.NewHeight(1, 9)} {
		dst.put(t, host.FullConsensusStateKey(clientID, h), state)
		msgs, root, ts, err := UpdateWithTime(context.Background(), node{}, dst, "phoenix-1", "osmosis-1", clientID, h, "signer")
		if err != nil || len(msgs) != 0 || !bytes.Equal(root, state.Root.Hash) || !ts.Equal(state.Timestamp) {
			t.Fatalf("failed to reuse stored consensus %s: %v", h, err)
		}
	}
}
func TestReject(t *testing.T) {
	for _, test := range []string{"wrong source", "wrong target", "expired", "frozen", "bad signature", "bad trusted validator hash", "pruned", "missing consensus", "wrong revision"} {
		t.Run(test, func(t *testing.T) {
			src, dst, cs, state := pair(t)
			h := clienttypes.NewHeight(1, 12)
			source, target := "phoenix-1", "osmosis-1"
			switch test {
			case "wrong source":
				source = "injective-1"
			case "wrong target":
				target = "injective-1"
			case "expired":
				state.Timestamp = dst.tip.Time.Add(-cs.TrustingPeriod)
			case "frozen":
				cs.FrozenHeight = cs.LatestHeight
			case "bad signature":
				src.commits[12].Commit.Signatures[0].Signature[0] ^= 1
			case "bad trusted validator hash":
				state.NextValidatorsHash[0] ^= 1
			case "pruned":
				delete(src.vals, 11)
			case "missing consensus":
				h = clienttypes.NewHeight(1, 9)
			case "wrong revision":
				h = clienttypes.NewHeight(2, 12)
			}
			dst.put(t, host.FullClientStateKey(clientID), cs)
			dst.put(t, host.FullConsensusStateKey(clientID, cs.LatestHeight), state)
			msgs, root, err := Update(context.Background(), src, dst, source, target, clientID, h, "signer")
			if err == nil || msgs != nil || root != nil {
				t.Fatal("must fail closed")
			}
		})
	}
}

func TestValidatorRotation(t *testing.T) {
	src, dst, _, _ := pair(t)
	first, a := cmtypes.RandValidatorSet(1, 10)
	next, b := cmtypes.RandValidatorSet(1, 10)
	src.vals[11], src.vals[12] = first, next
	src.commits[11] = signed(t, "phoenix-1", 11, dst.tip.Time.Add(-time.Second), first, next, a[0])
	src.commits[12] = signed(t, "phoenix-1", 12, dst.tip.Time, next, next, b[0])
	state := tm.NewConsensusState(dst.tip.Time.Add(-10*time.Second), commitmenttypes.NewMerkleRoot(bytes.Repeat([]byte{10}, 32)), first.Hash())
	dst.put(t, host.FullConsensusStateKey(clientID, clienttypes.NewHeight(1, 10)), state)
	msgs, root, err := Update(context.Background(), src, dst, "phoenix-1", "osmosis-1", clientID, clienttypes.NewHeight(1, 12), "signer")
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 2 || !bytes.Equal(root, src.commits[12].AppHash) {
		t.Fatal("expected intermediate update")
	}
}

func TestPagination(t *testing.T) {
	vals, _ := cmtypes.RandValidatorSet(110, 10)
	src := node{vals: map[int64]*cmtypes.ValidatorSet{11: vals}}
	if _, err := Validators(context.Background(), src, 11, vals.Hash()); err != nil {
		t.Fatal(err)
	}
}
