package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	cjson "github.com/cometbft/cometbft/libs/json"
	core "github.com/cometbft/cometbft/rpc/core/types"
	cm "github.com/cometbft/cometbft/types"
	codectypes "github.com/cosmos/cosmos-sdk/codec/types"
	txtypes "github.com/cosmos/cosmos-sdk/types/tx"
	channel "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	"github.com/stretchr/testify/require"
)

const memoSigner = "cosmos1aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func testMemoTx(t *testing.T, kind string, mixed bool) []byte {
	p := channel.Packet{SourcePort: "transfer", DestinationPort: "transfer", SourceChannel: "channel-1", DestinationChannel: "channel-2", Sequence: 9, Data: []byte("private transfer memo")}
	var relay *codectypes.Any
	var err error
	if kind == "recv" {
		relay, err = codectypes.NewAnyWithValue(&channel.MsgRecvPacket{Packet: p, Signer: memoSigner})
	} else {
		relay, err = codectypes.NewAnyWithValue(&channel.MsgAcknowledgement{Packet: p, Signer: memoSigner})
	}
	require.NoError(t, err)
	body := txtypes.TxBody{Messages: []*codectypes.Any{{TypeUrl: "/ibc.core.client.v1.MsgUpdateClient"}, relay}, Memo: "relay " + kind}
	if mixed {
		body.Messages = append(body.Messages, &codectypes.Any{TypeUrl: "/ibc.applications.transfer.v1.MsgTransfer"})
	}
	data, err := body.Marshal()
	require.NoError(t, err)
	raw, err := (&txtypes.TxRaw{BodyBytes: data}).Marshal()
	require.NoError(t, err)
	return raw
}

func TestMemoRelayOnly(t *testing.T) {
	k := memoKey{kind: "ack", signer: memoSigner, src: "channel-1", dst: "channel-2", sequence: "9"}
	require.Equal(t, "relay ack", relayMemo(testMemoTx(t, "ack", false), k))
	require.Empty(t, relayMemo(testMemoTx(t, "ack", true), k))
	require.Empty(t, relayMemo(testMemoTx(t, "recv", false), k))
	k.sequence = "10"
	require.Empty(t, relayMemo(testMemoTx(t, "ack", false), k))
	require.Empty(t, cleanMemo("unsafe\n"))
	require.Empty(t, cleanMemo(string(bytes.Repeat([]byte("x"), 257))))
}

func TestMemoVerifiedAndCached(t *testing.T) {
	txs := cm.Txs{testMemoTx(t, "recv", true), testMemoTx(t, "recv", false)}
	head := cm.Header{ChainID: "dst", Height: 71, ValidatorsHash: bytes.Repeat([]byte{7}, 32), DataHash: txs.Hash()}
	var commits, blocks atomic.Int32
	handler := func(method string, output any) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				Method string
				Params struct{ Height string }
			}
			if r.Method != "POST" || json.NewDecoder(r.Body).Decode(&req) != nil || req.Method != method || req.Params.Height != "71" {
				t.Error("unexpected request")
				w.WriteHeader(400)
				return
			}
			if method == "commit" {
				commits.Add(1)
			} else {
				blocks.Add(1)
			}
			if method == "block" && blocks.Load() > 1 {
				output = core.ResultBlock{Block: &cm.Block{Header: head, Data: cm.Data{Txs: cm.Txs{txs[0], txs[1], txs[0]}}}}
			}
			b, e := cjson.Marshal(output)
			if e != nil {
				t.Error(e)
				return
			}
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":1,"result":%s}`, b)
		}
	}
	local := httptest.NewServer(handler("commit", core.ResultCommit{SignedHeader: cm.SignedHeader{Header: &head}}))
	defer local.Close()
	data := &cm.Block{Header: head, Data: cm.Data{Txs: txs}}
	remote := httptest.NewTLSServer(handler("block", core.ResultBlock{Block: data}))
	defer remote.Close()
	_, err := newMemoReader(Bridge{RPC: local.URL, ExecutionRPC: local.URL}, local.Client())
	require.Error(t, err)
	m, err := newMemoReader(Bridge{Chain: "dst", RPC: local.URL, ExecutionRPC: remote.URL}, remote.Client())
	require.NoError(t, err)
	var in raceInput
	require.NoError(t, json.Unmarshal([]byte(`{"chain":"dst","mode":"unsigned","races":[{"source":{"chain":"src","channel":"channel-1"},"destination":{"chain":"dst","channel":"channel-2"},"kind":"recv","sequence":"9","winner":{"height":71,"tx_index":1,"relay_memo":"forged","event_signer":"`+memoSigner+`"}}]}`), &in))
	a, err := NewAnalytics([]Feed{{Chain: "dst"}, {Chain: "src"}}, "")
	require.NoError(t, err)
	k := keyOf(in.Rows[0].Source, in.Rows[0].Destination, "9")
	a.history[k] = savedObservation{Packet: packet{packetKey: k, RecvHeight: 71, RecvSigner: memoSigner}}
	m.attach(t.Context(), &in)
	require.Equal(t, "relay recv", in.Rows[0].Winner.Memo)
	a.race(in)
	require.Equal(t, "relay recv", a.history[k].Packet.RecvMemo)
	m.attach(t.Context(), &in)
	require.EqualValues(t, 1, commits.Load())
	require.EqualValues(t, 1, blocks.Load())

	clear(m.cache)
	m.attach(t.Context(), &in)
	require.Empty(t, in.Rows[0].Winner.Memo, "tampered transaction root")
	in.Rows[0].Winner.Index = nil
	in.Rows[0].Winner.Memo = "forged"
	m.attach(t.Context(), &in)
	require.Empty(t, in.Rows[0].Winner.Memo)
	require.EqualValues(t, 2, commits.Load())
	m.chain = "other"
	txs, _ = m.transactions(t.Context(), 71)
	require.Empty(t, txs)
	require.EqualValues(t, 2, blocks.Load(), "wrong local chain must prevent remote access")
	in.Rows[0].Winner.Signer = "cosmos1bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	a.race(in)
	require.Empty(t, a.history[k].Packet.RecvMemo, "conflicting winners clear attribution")
}

func TestRPCSampleIsNotSoftwareEvidence(t *testing.T) {
	txs := cm.Txs{testMemoTx(t, "recv", false)}
	h := cm.Header{ChainID: "dst", Height: 71, ValidatorsHash: bytes.Repeat([]byte{7}, 32), DataHash: txs.Hash()}
	block, err := cjson.Marshal(core.ResultBlock{Block: &cm.Block{Header: h, Data: cm.Data{Txs: txs}}})
	require.NoError(t, err)
	local := httptest.NewServer(http.NotFoundHandler())
	defer local.Close()
	remote := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprintf(w, `{"result":%s}`, block) }))
	defer remote.Close()
	cfg := Bridge{Chain: "dst", RPC: local.URL, ExecutionRPC: remote.URL}
	var in raceInput
	require.NoError(t, json.Unmarshal([]byte(`{"chain":"dst","mode":"unsigned","races":[{"source":{"chain":"src","channel":"channel-1"},"destination":{"chain":"dst","channel":"channel-2"},"kind":"recv","sequence":"9","winner":{"height":71,"tx_index":0,"event_signer":"`+memoSigner+`"}}]}`), &in))
	m, err := newMemoReader(cfg, remote.Client())
	require.NoError(t, err)
	m.attach(t.Context(), &in)
	require.Empty(t, in.Rows[0].Winner.Sample)
	cfg.HistoricalSamples = true
	m, err = newMemoReader(cfg, remote.Client())
	require.NoError(t, err)
	for range 2 {
		m.attach(t.Context(), &in)
		require.Equal(t, "relay recv", in.Rows[0].Winner.Sample)
		require.Empty(t, in.Rows[0].Winner.Memo)
	}
	a, err := NewAnalytics([]Feed{{Chain: "dst"}, {Chain: "src"}}, "")
	require.NoError(t, err)
	k := keyOf(in.Rows[0].Source, in.Rows[0].Destination, "9")
	a.history[k] = savedObservation{Packet: packet{packetKey: k, RecvHeight: 71, Recv: 9900}}
	in.Rows[0].Winner.Sample = "Hermes v1.13"
	a.race(in)
	r := a.report(10000, 2400, "", "")
	require.Equal(t, "Unknown", r.Software[0].Software)
	require.Empty(t, r.Groups[0].Memo)
	require.Equal(t, []memoExample{{Text: "Hermes v1.13", Chain: "dst", Count: 1, RPC: true}}, r.Paths[0].Software[0].Examples)
	in.Rows[0].Winner.Memo = "Streamer"
	a.race(in)
	require.Empty(t, a.history[k].Packet.RecvSample)
	require.Equal(t, "Streamer", a.report(10000, 2400, "", "").Software[0].Software)
}
