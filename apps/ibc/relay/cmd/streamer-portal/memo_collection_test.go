package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	cjson "github.com/cometbft/cometbft/libs/json"
	core "github.com/cometbft/cometbft/rpc/core/types"
	cm "github.com/cometbft/cometbft/types"
	txtypes "github.com/cosmos/cosmos-sdk/types/tx"
	"github.com/stretchr/testify/require"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func withText(t *testing.T, tx []byte, text string) []byte {
	var raw txtypes.TxRaw
	var b txtypes.TxBody
	require.NoError(t, raw.Unmarshal(tx))
	require.NoError(t, b.Unmarshal(raw.BodyBytes))
	b.Memo = text
	body, e := b.Marshal()
	require.NoError(t, e)
	raw.BodyBytes = body
	out, e := raw.Marshal()
	require.NoError(t, e)
	return out
}
func TestMemoStatusAndScope(t *testing.T) {
	k := memoKey{kind: "recv", signer: memoSigner, src: "channel-1", dst: "channel-2", sequence: "9"}
	for _, tc := range []struct {
		mixed       bool
		memo, state string
	}{{true, "", "empty"}, {false, "", "empty"}, {true, "private", "excluded"}, {false, "bad\n", "excluded"}, {false, "Hermes", "verified"}} {
		tx := withText(t, testMemoTx(t, "recv", tc.mixed), tc.memo)
		text, status := verifiedLabel(tx, k, "transfer", "transfer")
		require.Equal(t, tc.state, status)
		if status != "verified" {
			require.Empty(t, text)
		}
		_, status = verifiedLabel(tx, k, "other", "transfer")
		require.Empty(t, status)
	}
	a, _ := NewAnalytics(nil, "")
	board := attribution{}
	for _, v := range [][2]string{{"", ""}, {"", "empty"}, {"", "excluded"}, {"custom", "verified"}, {"hermes", "verified"}} {
		a.creditLeg(discoveredPath{}, "dst", memoSigner, v[0], "", v[1], false, nil, &board)
	}
	u := board.bySoftware["Unknown"]
	require.Equal(t, []int{1, 1, 1, 1}, []int{u.Missing, u.Empty, u.Excluded, u.Unrecognised})
	require.Equal(t, 1, board.bySoftware["Hermes"].Recovered)
}
func TestVerifiedMemoHistory(t *testing.T) {
	now := time.Now()
	txs := cm.Txs{testMemoTx(t, "recv", true), withText(t, testMemoTx(t, "recv", false), "relayed | hermes 1.13.2")}
	head := cm.Header{ChainID: "dst", Height: 10, ValidatorsHash: bytes.Repeat([]byte{7}, 32), DataHash: txs.Hash()}
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Method string }
		if json.NewDecoder(r.Body).Decode(&req) != nil {
			t.Error("bad request")
			return
		}
		switch req.Method {
		case "commit":
			b, _ := cjson.Marshal(core.ResultCommit{SignedHeader: cm.SignedHeader{Header: &head}})
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":1,"result":%s}`, b)
		case "block_results":
			ev := strings.ReplaceAll(relayResult(ibc.Receive, "transfer", "9", "1", memoSigner), "channel-5", "channel-2")
			fmt.Fprintf(w, `{"result":{"height":"10","txs_results":[{"code":4,"events":[%s]},{"code":0,"events":[%s]}]}}`, ev, ev)
		default:
			t.Error("unexpected reader call")
		}
	}))
	defer local.Close()
	remote := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Method string }
		if json.NewDecoder(r.Body).Decode(&req) != nil || req.Method != "block" {
			t.Error("bad remote call")
			return
		}
		b, _ := cjson.Marshal(core.ResultBlock{Block: &cm.Block{Header: head, Data: cm.Data{Txs: txs}}})
		fmt.Fprintf(w, `{"jsonrpc":"2.0","id":1,"result":%s}`, b)
	}))
	defer remote.Close()
	m, err := newMemoReader(Bridge{Chain: "dst", RPC: local.URL, ExecutionRPC: remote.URL}, remote.Client())
	require.NoError(t, err)
	m.localClient = local.Client()
	path := discoveredPath{packetPath{"src", "dst", "channel-1", "channel-2"}, "transfer", "transfer"}
	for _, mode := range []string{"embedded", "verified external"} {
		for _, passive := range []bool{false, true} {
			f := Feed{Chain: "dst", Mode: mode}
			file := filepath.Join(t.TempDir(), "history")
			open := func() *Analytics {
				a, e := NewAnalytics([]Feed{f, {Chain: "src"}}, file)
				require.NoError(t, e)
				if !passive {
					a.routes = map[packetPath]bool{path.packetPath: true}
				}
				require.NoError(t, a.setCounterparties(nil))
				require.NoError(t, a.loadDiscovery())
				a.health["dst"] = feedHealth{Status: "fresh", Seen: now.UnixMilli(), Height: 11}
				return a
			}
			a := open()
			if passive {
				a.storeEvent("dst", ibc.Observation{Kind: ibc.Receive, SrcChannel: "channel-1", DstChannel: "channel-2", SrcPort: "transfer", DstPort: "transfer", Sequence: "9", Seen: now.UnixMilli() - 1, Height: 10})
				winners, _ := outcomeSigners(outcomes(strings.ReplaceAll(relayResult(ibc.Receive, "transfer", "9", "1", memoSigner), "channel-5", "channel-2")), 10)
				require.Equal(t, 1, a.creditBlock("dst", 10, winners))
			} else {
				key := packetKey{path.packetPath, "9"}
				a.history[key] = savedObservation{Packet: packet{packetKey: key, Recv: now.UnixMilli() - 1, RecvHeight: 10, RecvPosition: 2, RecvSigner: memoSigner}}
			}
			jobs := a.memoJobs(f, nil, now)
			require.Len(t, jobs, 1)
			got := a.fetchLabels(context.Background(), m, jobs[0])
			require.EqualValues(t, 1, got.Matched)
			if passive {
				require.EqualValues(t, 1, got.Results)
			} else {
				require.Zero(t, got.Results)
			}
			require.False(t, a.storeLabel(10, jobs[0].targets[0], "overwrite", "verified"))
			a.checkpointDiscovery()
			require.NoError(t, a.save())
			a = open()
			require.Empty(t, a.memoJobs(f, nil, now))
			r := a.report(now.UnixMilli(), 60000, "", "")
			require.Len(t, r.Software, 1)
			require.Equal(t, "Hermes", r.Software[0].Software)
			require.Equal(t, 1, r.Software[0].Recovered)
		}
	}
}
