package proof

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"cosmossdk.io/log"
	"cosmossdk.io/store/metrics"
	"cosmossdk.io/store/rootmulti"
	storetypes "cosmossdk.io/store/types"
	cmtbytes "github.com/cometbft/cometbft/libs/bytes"
	rpcclient "github.com/cometbft/cometbft/rpc/client"
	rpchttp "github.com/cometbft/cometbft/rpc/client/http"
	ctypes "github.com/cometbft/cometbft/rpc/core/types"
	db "github.com/cosmos/cosmos-db"
	sdk "github.com/cosmos/cosmos-sdk/types"
	clienttypes "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	channeltypes "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	host "github.com/cosmos/ibc-go/v8/modules/core/24-host"
)

var _ Querier = (*rpchttp.HTTP)(nil)

// Serve real IAVL and multistore proofs, including non-membership of a
// missing receipt between two existing keys. No external RPC is needed.
type queryStore struct {
	*rootmulti.Store
	alter func(*ctypes.ResultABCIQuery)
}

func (q queryStore) ABCIQueryWithOptions(ctx context.Context, path string, key cmtbytes.HexBytes, opts rpcclient.ABCIQueryOptions) (*ctypes.ResultABCIQuery, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if path != "/store/ibc/key" || !opts.Prove || opts.Height != 2 {
		return nil, errors.New("unexpected proof query")
	}
	res, err := q.Query(&storetypes.RequestQuery{Path: strings.TrimPrefix(path, "/store"), Data: key, Prove: opts.Prove, Height: opts.Height})
	if err != nil {
		return nil, err
	}
	out := new(ctypes.ResultABCIQuery)
	out.Response.Key = res.Key
	out.Response.Value = res.Value
	out.Response.ProofOps = res.ProofOps
	out.Response.Height = res.Height
	if q.alter != nil {
		q.alter(out)
	}
	return out, nil
}

func fixture(t *testing.T) (queryStore, channeltypes.Packet, []byte, []byte) {
	t.Helper()
	mem := db.NewMemDB()
	t.Cleanup(func() { _ = mem.Close() })
	ms := rootmulti.NewStore(mem, log.NewNopLogger(), metrics.NewNoOpMetrics())
	key := storetypes.NewKVStoreKey("ibc")
	ms.MountStoreWithDB(key, storetypes.StoreTypeIAVL, nil)
	ms.MountStoreWithDB(storetypes.NewKVStoreKey("bank"), storetypes.StoreTypeIAVL, nil)
	if err := ms.LoadLatestVersion(); err != nil {
		t.Fatal(err)
	}
	p := channeltypes.NewPacket([]byte("original data"), 17, "transfer", "channel-255", "transfer", "channel-151", clienttypes.NewHeight(1, 3), 0)
	ack := []byte("{\"result\":\"AQ==\"}")
	ms.Commit() // genesis
	kv := ms.GetKVStore(key)
	kv.Set(host.PacketCommitmentKey(p.SourcePort, p.SourceChannel, p.Sequence), channeltypes.CommitPacket(nil, p))
	kv.Set(host.PacketAcknowledgementKey(p.DestinationPort, p.DestinationChannel, p.Sequence), channeltypes.CommitAcknowledgement(ack))
	for _, seq := range []uint64{16, 18} {
		kv.Set(host.PacketReceiptKey(p.DestinationPort, p.DestinationChannel, seq), []byte{1})
	}
	return queryStore{Store: ms}, p, ack, ms.Commit().Hash
}

func TestBuildSDKProofs(t *testing.T) {
	rpc, p, ack, root := fixture(t)
	height := clienttypes.NewHeight(1, 3)
	signer := sdk.AccAddress(make([]byte, 20)).String()
	for _, kind := range []string{"recv", "ack", "timeout"} {
		t.Run(kind, func(t *testing.T) {
			msg, err := Build(t.Context(), rpc, kind, p, ack, height, root, signer)
			if err != nil {
				t.Fatal(err)
			}
			if err := msg.(interface{ ValidateBasic() error }).ValidateBasic(); err != nil {
				t.Fatal(err)
			}
			var want sdk.Msg
			switch kind {
			case "recv":
				want = channeltypes.NewMsgRecvPacket(p, msg.(*channeltypes.MsgRecvPacket).ProofCommitment, height, signer)
			case "ack":
				want = channeltypes.NewMsgAcknowledgement(p, ack, msg.(*channeltypes.MsgAcknowledgement).ProofAcked, height, signer)
			case "timeout":
				want = channeltypes.NewMsgTimeout(p, p.Sequence, msg.(*channeltypes.MsgTimeout).ProofUnreceived, height, signer)
			}
			if msg.String() != want.String() {
				t.Fatal("wrong message fields")
			}
			if msg, err := Build(t.Context(), rpc, kind, p, ack, height, bytes.Repeat([]byte{42}, 32), signer); err == nil || msg != nil {
				t.Fatal("accepted an unrelated header")
			}
		})
	}
}

func TestRejectInvalidQueries(t *testing.T) {
	rpc, p, ack, root := fixture(t)
	for k, alter := range map[string]func(*ctypes.ResultABCIQuery){
		"wrong height":             func(q *ctypes.ResultABCIQuery) { q.Response.Height++ },
		"wrong key":                func(q *ctypes.ResultABCIQuery) { q.Response.Key = []byte("wrong") },
		"query error":              func(q *ctypes.ResultABCIQuery) { q.Response.Code = 1 },
		"missing proof":            func(q *ctypes.ResultABCIQuery) { q.Response.ProofOps = nil },
		"corrupt proof":            func(q *ctypes.ResultABCIQuery) { q.Response.ProofOps.Ops[0].Data = []byte{0xff} },
		"missing multistore proof": func(q *ctypes.ResultABCIQuery) { q.Response.ProofOps.Ops = q.Response.ProofOps.Ops[:1] },
	} {
		t.Run(k, func(t *testing.T) {
			modified := rpc
			modified.alter = alter
			if msg, err := Build(t.Context(), modified, "recv", p, ack, clienttypes.NewHeight(1, 3), root, "sender"); err == nil || msg != nil {
				t.Fatal("invalid response accepted")
			}
		})
	}
}

func TestRejectMismatches(t *testing.T) {
	rpc, p, ack, root := fixture(t)
	invalid := func(kind string, p channeltypes.Packet, ack []byte, h uint64) {
		t.Helper()
		if msg, err := Build(t.Context(), rpc, kind, p, ack, clienttypes.NewHeight(1, h), root, "sender"); err == nil || msg != nil {
			t.Fatal("unexpected message for", kind)
		}
	}
	invalid("invalid", p, ack, 3)
	invalid("recv", p, ack, 1)
	invalid("recv", p, ack, 2)
	invalid("ack", p, nil, 3)
	invalid("ack", p, []byte("forged"), 3)
	changed := p
	changed.Data = []byte("changed")
	invalid("recv", changed, ack, 3)
	changed = p
	changed.SourcePort = "wrong"
	invalid("recv", changed, ack, 3)
	changed = p
	changed.TimeoutHeight = clienttypes.NewHeight(1, 4)
	invalid("timeout", changed, ack, 3)
	p.Sequence = 18 // receipt already present
	invalid("timeout", p, ack, 3)
	rpc.alter = func(q *ctypes.ResultABCIQuery) { q.Response.Value = nil }
	invalid("timeout", p, ack, 3)
}

func TestVerifyOriginalPacket(t *testing.T) {
	q, p, _, root := fixture(t)
	msg, err := Build(t.Context(), q, "recv", p, nil, clienttypes.NewHeight(1, 3), root, "observer")
	if err != nil {
		t.Fatal(err)
	}
	b := msg.(*channeltypes.MsgRecvPacket).ProofCommitment
	if err = VerifyPacket(p, root, b); err != nil {
		t.Fatal(err)
	}
	if VerifyPacket(p, make([]byte, 32), b) == nil || VerifyPacket(p, root, b[:10]) == nil {
		t.Fatal("accepted bad evidence")
	}
	p.Data = append(p.Data, ' ')
	if VerifyPacket(p, root, b) == nil {
		t.Fatal("accepted changed packet")
	}
}
