package relay

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"cosmossdk.io/log"
	"cosmossdk.io/store/metrics"
	"cosmossdk.io/store/rootmulti"
	st "cosmossdk.io/store/types"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	abci "github.com/cometbft/cometbft/abci/types"
	cmbytes "github.com/cometbft/cometbft/libs/bytes"
	rpc "github.com/cometbft/cometbft/rpc/client"
	ctypes "github.com/cometbft/cometbft/rpc/core/types"
	cm "github.com/cometbft/cometbft/types"
	"github.com/cometbft/cometbft/version"
	db "github.com/cosmos/cosmos-db"
	codectypes "github.com/cosmos/cosmos-sdk/codec/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	"github.com/cosmos/gogoproto/proto"
	client "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	conn "github.com/cosmos/ibc-go/v8/modules/core/03-connection/types"
	channel "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	commitment "github.com/cosmos/ibc-go/v8/modules/core/23-commitment/types"
	host "github.com/cosmos/ibc-go/v8/modules/core/24-host"
	tm "github.com/cosmos/ibc-go/v8/modules/light-clients/07-tendermint"
)

// Each node serves its own Cosmos IAVL state. Only the target has a trusted
// consensus state, which binds the peer's height-three header to version two.
type prepareNode struct {
	store *rootmulti.Store
	kv    st.KVStore
	vals  *cm.ValidatorSet
	tip   *ctypes.ResultCommit
	block *ctypes.ResultBlockResults
}

func (n *prepareNode) Commit(_ context.Context, h *int64) (*ctypes.ResultCommit, error) {
	if h != nil && *h != n.tip.Height {
		return nil, errors.New("unexpected historical commit")
	}
	return n.tip, nil
}
func (n *prepareNode) Validators(_ context.Context, h *int64, page, limit *int) (*ctypes.ResultValidators, error) {
	if *h != n.tip.Height || *page != 1 || *limit < 1 {
		return nil, errors.New("unexpected validator query")
	}
	return &ctypes.ResultValidators{BlockHeight: *h, Count: 1, Total: 1, Validators: n.vals.Validators}, nil
}
func (n *prepareNode) BlockResults(_ context.Context, h *int64) (*ctypes.ResultBlockResults, error) {
	if n.block == nil || h == nil || *h != n.block.Height {
		return nil, errors.New("wrong event source")
	}
	return n.block, nil
}
func (n *prepareNode) ABCIQueryWithOptions(_ context.Context, path string, key cmbytes.HexBytes, opts rpc.ABCIQueryOptions) (*ctypes.ResultABCIQuery, error) {
	if path != "/store/ibc/key" || opts.Height == 0 {
		return nil, errors.New("expected pinned IBC query")
	}
	r, err := n.store.Query(&st.RequestQuery{Path: strings.TrimPrefix(path, "/store"), Height: opts.Height, Data: key, Prove: opts.Prove})
	if err != nil {
		return nil, err
	}
	return &ctypes.ResultABCIQuery{Response: abci.ResponseQuery{Height: r.Height, Key: r.Key, Value: r.Value, ProofOps: r.ProofOps}}, nil
}

func (n *prepareNode) put(t *testing.T, key []byte, msg proto.Message) {
	t.Helper()
	b, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	n.kv.Set(key, b)
}

func newPrepareNode(t *testing.T, a, b ibc.End, local, remote string) *prepareNode {
	t.Helper()
	mem := db.NewMemDB()
	t.Cleanup(func() { _ = mem.Close() })
	store := rootmulti.NewStore(mem, log.NewNopLogger(), metrics.NewNoOpMetrics())
	key := st.NewKVStoreKey("ibc")
	store.MountStoreWithDB(key, st.StoreTypeIAVL, nil)
	store.MountStoreWithDB(st.NewKVStoreKey("bank"), st.StoreTypeIAVL, nil)
	if err := store.LoadLatestVersion(); err != nil {
		t.Fatal(err)
	}
	store.Commit()
	n := &prepareNode{store: store, kv: store.GetKVStore(key)}
	ch := channel.NewChannel(channel.OPEN, channel.UNORDERED, channel.NewCounterparty(b.PortID(), b.Channel), []string{"connection-7"}, "ics20-1")
	co := conn.NewConnectionEnd(conn.OPEN, local, conn.NewCounterparty(remote, "connection-7", commitment.NewMerklePrefix([]byte("ibc"))), conn.GetCompatibleVersions(), 0)
	n.put(t, host.ChannelKey(a.PortID(), a.Channel), &ch)
	n.put(t, host.ConnectionKey("connection-7"), &co)
	return n
}

func (n *prepareNode) seal(t *testing.T, chain string, at time.Time) {
	t.Helper()
	vals, priv := cm.RandValidatorSet(1, 10)
	n.vals = vals
	h := &cm.Header{ChainID: chain, Height: 3, Time: at, ValidatorsHash: vals.Hash(), NextValidatorsHash: vals.Hash(), ProposerAddress: vals.Proposer.Address, AppHash: n.store.Commit().Hash}
	h.Version.Block = version.BlockProtocol
	c := &cm.Commit{Height: 3, BlockID: cm.BlockID{Hash: h.Hash(), PartSetHeader: cm.PartSetHeader{Total: 1, Hash: bytes.Repeat([]byte{1}, 32)}},
		Signatures: []cm.CommitSig{{BlockIDFlag: cm.BlockIDFlagCommit, ValidatorAddress: vals.Proposer.Address, Timestamp: at}}}
	vote := c.GetVote(0).ToProto()
	if err := priv[0].SignVote(chain, vote); err != nil {
		t.Fatal(err)
	}
	c.Signatures[0].Signature = vote.Signature
	n.tip = &ctypes.ResultCommit{SignedHeader: cm.SignedHeader{Header: h, Commit: c}}
	n.store.Commit()
}

func prepareCase(t *testing.T, src, dst ibc.End, kind, mode string) ([]sdk.Msg, error) {
	t.Helper()
	at := time.Now().UTC().Add(-time.Second)
	expiry := at.Add(time.Minute)
	if kind == "timeout" {
		expiry = at
	}
	here, there := src, dst
	if kind == "recv" {
		here, there = dst, src
	}
	const a, b = "07-tendermint-3", "07-tendermint-4"
	local, peer := newPrepareNode(t, here, there, a, b), newPrepareNode(t, there, here, b, a)
	data := []byte(`{"denom":"uatom","amount":"5","sender":"alice","receiver":"bob"}`)
	ack := []byte(`{"result":"AQ=="}`)
	if src.PortID() != "transfer" || dst.PortID() != "transfer" {
		data = []byte{0, 255, 17}
		ack = []byte{9, 0, 254}
	}
	if mode == "ordered" || mode == "wrong counterparty" || mode == "wrong version" {
		c := channel.NewChannel(channel.OPEN, channel.UNORDERED, channel.NewCounterparty(there.PortID(), there.Channel), []string{"connection-7"}, "ics20-1")
		switch mode {
		case "ordered":
			c.Ordering = channel.ORDERED
		case "wrong counterparty":
			c.Counterparty.PortId = "transfer"
		case "wrong version":
			c.Version = "unknown"
		}
		local.put(t, host.ChannelKey(here.PortID(), here.Channel), &c)
	}
	p := channel.NewPacket(data, 17, src.PortID(), src.Channel, dst.PortID(), dst.Channel, client.ZeroHeight(), uint64(expiry.UnixNano()))
	send, recv := local, peer
	if kind == "recv" {
		send, recv = peer, local
	}
	send.kv.Set(host.PacketCommitmentKey(src.PortID(), src.Channel, 17), channel.CommitPacket(nil, p))
	if kind == "ack" || mode == "received" {
		recv.kv.Set(host.PacketReceiptKey(dst.PortID(), dst.Channel, 17), []byte{1})
	}
	hint := ibc.Event{Kind: ibc.Send, Src: src, Dst: dst, Sequence: "17", Height: 2}
	origin := send
	if kind == "ack" {
		origin = recv
		hint.Kind = ibc.WriteAck
		recv.kv.Set(host.PacketAcknowledgementKey(dst.PortID(), dst.Channel, 17), channel.CommitAcknowledgement(ack))
	}
	attrs := map[string]string{
		"packet_src_port": src.PortID(), "packet_src_channel": src.Channel,
		"packet_dst_port": dst.PortID(), "packet_dst_channel": dst.Channel,
		"packet_sequence": "17", "packet_data_hex": hex.EncodeToString(data),
		"packet_timeout_height": "0-0", "packet_timeout_timestamp": strconv.FormatUint(p.TimeoutTimestamp, 10),
	}
	if kind == "ack" {
		attrs["packet_ack_hex"] = hex.EncodeToString(ack)
	}
	e := abci.Event{Type: hint.Kind}
	for k, v := range attrs {
		e.Attributes = append(e.Attributes, abci.EventAttribute{Key: k, Value: v})
	}
	origin.block = &ctypes.ResultBlockResults{Height: 2, TxsResults: []*abci.ExecTxResult{{Events: []abci.Event{e}}}}
	peer.seal(t, there.Chain, at)
	h := client.NewHeight(client.ParseChainID(there.Chain), 3)
	cs := tm.NewClientState(there.Chain, tm.DefaultTrustLevel, time.Hour, 24*time.Hour, time.Minute, h, commitment.GetSDKSpecs(), nil)
	state := tm.NewConsensusState(at, commitment.NewMerkleRoot(peer.tip.AppHash), peer.tip.NextValidatorsHash)
	switch mode {
	case "premature":
		state.Timestamp = at.Add(-time.Second)
	case "update":
		h = client.NewHeight(client.ParseChainID(there.Chain), 2)
		cs.LatestHeight = h
		state.Timestamp = at.Add(-time.Second)
		state.Root.Hash = bytes.Repeat([]byte{7}, 32)
	case "wrong root":
		state.Root.Hash = bytes.Repeat([]byte{42}, 32)
	}
	for k, v := range map[string]proto.Message{host.FullClientStatePath(a): cs, host.FullConsensusStatePath(a, h): state} {
		packed, err := codectypes.NewAnyWithValue(v)
		if err != nil {
			t.Fatal(err)
		}
		local.put(t, []byte(k), packed)
	}
	local.seal(t, here.Chain, at)
	j := Job{Kind: kind, Hint: hint}
	signer := sdk.AccAddress(make([]byte, 20)).String()
	if mode == "pruned" {
		file := t.TempDir() + "/journal"
		if err := reconcilePackets(t.Context(), file+".packets", local, []Job{j}); err != nil {
			t.Fatal(err)
		}
		local.block = nil
		restarted := &ledger{file: file}
		swapped := j
		if swapped.Hint.Src.Port != "" {
			swapped.Hint.Src.Port = ""
		} else {
			swapped.Hint.Dst.Port = ""
		}
		if _, err := restarted.loadPacket(swapped); err == nil {
			t.Fatal("accepted packet under different port")
		}
		return restarted.prepare(t.Context(), local, remoteFixture(t, peer, there.Chain), here, there, j, signer)
	}
	return Prepare(t.Context(), local, remoteFixture(t, peer, there.Chain), here, there, j, signer)
}

func TestPrepareAcrossChannels(t *testing.T) {
	for _, r := range []ibc.Route{
		{A: ibc.End{Chain: "phoenix-1", Channel: "channel-1"}, B: ibc.End{Chain: "osmosis-1", Channel: "channel-251"}},
		{A: ibc.End{Chain: "phoenix-1", Channel: "channel-255"}, B: ibc.End{Chain: "injective-1", Channel: "channel-151"}},
		{A: ibc.End{Chain: "osmosis-1", Channel: "channel-122"}, B: ibc.End{Chain: "injective-1", Channel: "channel-8"}},
	} {
		for _, dir := range []ibc.Route{r, {A: r.B, B: r.A}} {
			for _, kind := range []string{"recv", "ack", "timeout"} {
				t.Run(dir.A.Chain+"-"+dir.B.Chain+"/"+kind, func(t *testing.T) {
					msgs, err := prepareCase(t, dir.A, dir.B, kind, "")
					if err != nil {
						t.Fatal(err)
					}
					if len(msgs) != 1 {
						t.Fatalf("unexpected updates: %d messages", len(msgs))
					}
					if err := msgs[0].(interface{ ValidateBasic() error }).ValidateBasic(); err != nil {
						t.Fatal(err)
					}
					switch kind {
					case "recv":
						if m := msgs[0].(*channel.MsgRecvPacket); len(m.ProofCommitment) == 0 || m.Packet.Sequence != 17 {
							t.Fatal("bad recv")
						}
					case "ack":
						if m := msgs[0].(*channel.MsgAcknowledgement); len(m.ProofAcked) == 0 || string(m.Acknowledgement) != `{"result":"AQ=="}` {
							t.Fatal("bad ack")
						}
					case "timeout":
						if m := msgs[0].(*channel.MsgTimeout); len(m.ProofUnreceived) == 0 || m.Packet.Sequence != 17 {
							t.Fatal("bad timeout")
						}
					}
				})
			}
		}
	}
}

func TestPrepareRejectsIneligible(t *testing.T) {
	src, dst := ibc.End{Chain: "phoenix-1", Channel: "channel-255"}, ibc.End{Chain: "injective-1", Channel: "channel-151"}
	for _, tc := range []struct {
		kind, mode string
		want       error
	}{
		{"recv", "received", ErrDone}, {"timeout", "premature", ErrWait}, {"timeout", "received", nil}, {"recv", "wrong root", nil}, {"ack", "wrong root", nil}, {"timeout", "wrong root", nil},
	} {
		t.Run(tc.kind+"/"+tc.mode, func(t *testing.T) {
			msgs, err := prepareCase(t, src, dst, tc.kind, tc.mode)
			if err == nil || msgs != nil || tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("unexpected result: msgs=%d err=%v", len(msgs), err)
			}
		})
	}
}

func TestPrepareAtomicUpdate(t *testing.T) {
	src, dst := ibc.End{Chain: "phoenix-1", Channel: "channel-1"}, ibc.End{Chain: "osmosis-1", Channel: "channel-251"}
	for _, kind := range []string{"recv", "ack", "timeout"} {
		t.Run(kind, func(t *testing.T) {
			msgs, err := prepareCase(t, src, dst, kind, "update")
			if err != nil {
				t.Fatal(err)
			}
			if len(msgs) != 2 {
				t.Fatalf("expected client update then packet, got %d messages", len(msgs))
			}
			update := msgs[0].(*client.MsgUpdateClient)
			var h tm.Header
			if err := h.Unmarshal(update.ClientMessage.Value); err != nil {
				t.Fatal(err)
			}
			var proofHeight client.Height
			switch kind {
			case "recv":
				proofHeight = msgs[1].(*channel.MsgRecvPacket).ProofHeight
			case "ack":
				proofHeight = msgs[1].(*channel.MsgAcknowledgement).ProofHeight
			case "timeout":
				proofHeight = msgs[1].(*channel.MsgTimeout).ProofHeight
			}
			if !proofHeight.EQ(h.GetHeight()) || h.TrustedHeight != client.NewHeight(1, 2) {
				t.Fatal("proof height does not follow trusted update")
			}
		})
	}
}

func TestTimeoutWaitsForLocalSend(t *testing.T) {
	src, dst := ibc.End{Chain: "secret-4", Channel: "channel-16"}, ibc.End{Chain: "phoenix-1", Channel: "channel-3"}
	local := newPrepareNode(t, src, dst, "07-tendermint-38", "07-tendermint-4")
	local.seal(t, src.Chain, time.Now().UTC())
	j := Job{"timeout", ibc.Event{Kind: ibc.Send, Height: local.tip.Height + 1, Src: src, Dst: dst, Sequence: "17"}}
	if _, err := Prepare(t.Context(), local, nil, src, dst, j, "test"); !errors.Is(err, ErrWait) {
		t.Fatalf("lost send ahead of local store: %v", err)
	}
}
