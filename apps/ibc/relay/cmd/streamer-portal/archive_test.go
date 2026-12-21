package main

import (
	"bytes"
	"path/filepath"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	abci "github.com/cometbft/cometbft/abci/types"
	cm "github.com/cometbft/cometbft/types"
	codectypes "github.com/cosmos/cosmos-sdk/codec/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	channel "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	"github.com/stretchr/testify/require"
)

func archivedResult(t *testing.T, kind string, status channel.ResponseResultType) *abci.ExecTxResult {
	t.Helper()
	relay, err := codectypes.NewAnyWithValue(&channel.MsgRecvPacketResponse{Result: status})
	if kind == "ack" {
		relay, err = codectypes.NewAnyWithValue(&channel.MsgAcknowledgementResponse{Result: status})
	}
	require.NoError(t, err)
	data, err := (&sdk.TxMsgData{MsgResponses: []*codectypes.Any{{}, relay}}).Marshal()
	require.NoError(t, err)
	return &abci.ExecTxResult{Data: data}
}

func TestArchiveRootsAndNoops(t *testing.T) {
	now := time.Now()
	txs := cm.Txs{testMemoTx(t, "recv", false), testMemoTx(t, "ack", false)}
	results := []*abci.ExecTxResult{archivedResult(t, "recv", channel.SUCCESS), archivedResult(t, "ack", channel.SUCCESS)}
	j := archiveJob{header: cm.Header{ChainID: "dst", Height: 10, Time: now.Add(-time.Second), ValidatorsHash: bytes.Repeat([]byte{8}, 32), DataHash: txs.Hash()}, next: cm.Header{ChainID: "dst", Height: 11, Time: now, LastResultsHash: cm.NewResults(results).Hash()}}
	j.next.LastBlockID.Hash = j.header.Hash()
	var page headerPage
	page.Metas = append(page.Metas, struct {
		Header cm.Header `json:"header"`
	}{j.header})
	require.True(t, page.valid(j.next, 1))
	require.False(t, page.valid(j.next, 2))
	page.Metas[0].Header.Time = now.Add(-2 * time.Second)
	require.False(t, page.valid(j.next, 1))
	page.Metas[0].Header.ChainID = "fork"
	require.False(t, page.valid(j.next, 1))
	hits, ok := j.hits(txs, results)
	require.True(t, ok)
	require.Len(t, hits, 2)
	results[0].Events = []abci.Event{{Type: "message", Attributes: []abci.EventAttribute{{Key: "sender", Value: signerA}}}}
	unchanged, ok := j.hits(txs, results)
	require.True(t, ok)
	require.Equal(t, hits, unchanged)
	_, ok = j.hits(cm.Txs{txs[1], txs[0]}, results)
	require.False(t, ok)
	results[0].Code = 1
	_, ok = j.hits(txs, results)
	require.False(t, ok)
	results[1] = archivedResult(t, "ack", channel.NOOP)
	j.next.LastResultsHash = cm.NewResults(results).Hash()
	hits, ok = j.hits(txs, results)
	require.True(t, ok)
	require.Empty(t, hits)
	results[0] = nil
	_, ok = j.hits(txs, results)
	require.False(t, ok)
}

func TestArchiveCreditAndRestart(t *testing.T) {
	for _, ack := range []bool{false, true} {
		now := time.Now()
		at := now.Add(-4 * time.Hour)
		chain, kind, action, h := "dst", "recv", ibc.Receive, int64(0)
		if ack {
			chain, kind, action, h = "src", "ack", ibc.Acknowledge, 10
		}
		file := filepath.Join(t.TempDir(), "history")
		open := func() *Analytics {
			a, e := NewAnalytics([]Feed{{Chain: chain, Mode: "verified external"}}, file)
			require.NoError(t, e)
			require.NoError(t, a.setCounterparties(nil))
			require.NoError(t, a.loadDiscovery())
			a.health[chain] = feedHealth{Status: "fresh", Height: 10 + ibc.MaxBlocks, Seen: now.UnixMilli(), Mode: "verified external"}
			return a
		}
		a := open()
		ev := ibc.Observation{Kind: action, SrcChannel: "channel-1", DstChannel: "channel-2", SrcPort: "transfer", DstPort: "transfer", Sequence: "9", Seen: at.UnixMilli(), Height: h}
		a.storeEvent(chain, ev)
		p := a.archivePlan(chain, now.UnixMilli())
		txs := cm.Txs{testMemoTx(t, kind, false)}
		results := []*abci.ExecTxResult{archivedResult(t, kind, channel.SUCCESS)}
		j := archiveJob{header: cm.Header{ChainID: chain, Height: 10, DataHash: txs.Hash()}, next: cm.Header{Time: at, LastResultsHash: cm.NewResults(results).Hash()}, known: p.heights[10], legacy: p.clocks[at.UnixMilli()]}
		bad := j
		if ack {
			bad.header.Height++
		} else {
			bad.next.Time = at.Add(time.Millisecond)
		}
		n, l, ok := a.applyArchive(bad, txs, results)
		require.True(t, ok)
		require.Zero(t, n+l)
		n, l, ok = a.applyArchive(j, txs, results)
		require.True(t, ok)
		require.Equal(t, 1, n)
		require.Equal(t, 1, l)
		a.checkpointDiscovery()
		a = open()
		p = a.archivePlan(chain, now.UnixMilli())
		require.Empty(t, p.clocks)
		require.Empty(t, p.heights)
		path, _ := a.discoveryPath(chain, ev)
		v := a.discovery.packets[path][9]
		if ack {
			require.Equal(t, memoSigner, v.AckSigner)
			require.Equal(t, "relay ack", v.AckMemo)
		} else {
			require.Equal(t, memoSigner, v.RecvSigner)
			require.Equal(t, "relay recv", v.RecvMemo)
			require.EqualValues(t, 10, v.RecvHeight)
		}
	}
}
