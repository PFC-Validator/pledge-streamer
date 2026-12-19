package relay

import (
	"context"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	abci "github.com/cometbft/cometbft/abci/types"
	core "github.com/cometbft/cometbft/rpc/core/types"
	"github.com/cosmos/cosmos-sdk/types/bech32"
	"github.com/stretchr/testify/require"
	"path/filepath"
	"testing"
	"time"
)

func TestWinnerMessageAndHistory(t *testing.T) {
	attr := func(k, v string) abci.EventAttribute { return abci.EventAttribute{Key: k, Value: v} }
	for _, tc := range []struct{ kind, event, action string }{{"recv", ibc.Receive, "MsgRecvPacket"}, {"ack", ibc.Acknowledge, "MsgAcknowledgement"}} {
		e := ibc.Event{Kind: tc.event, Src: ibc.End{Chain: "phoenix-1", Channel: "channel-3"}, Dst: ibc.End{Chain: "secret-4", Channel: "channel-16"}, Height: 102, Sequence: "791"}
		message := func(i, s string) abci.Event {
			return abci.Event{Type: "message", Attributes: []abci.EventAttribute{attr("msg_index", i), attr("action", "/ibc.core.channel.v1."+tc.action), attr("sender", s)}}
		}
		packet := abci.Event{Type: e.Kind, Attributes: []abci.EventAttribute{attr("packet_sequence", "791"), attr("packet_src_channel", "channel-3"), attr("packet_dst_channel", "channel-16"), attr("packet_src_port", "transfer"), attr("packet_dst_port", "transfer"), attr("msg_index", "1")}}
		result := &abci.ExecTxResult{Events: []abci.Event{message("0", "other"), packet, message("1", "winner")}}
		block := &core.ResultBlockResults{Height: 102, TxsResults: []*abci.ExecTxResult{{Code: 1, Events: result.Events}, result}}
		signer, i, err := eventWinner(block, e)
		require.NoError(t, err)
		require.Equal(t, "winner", signer)
		require.Equal(t, 1, *i)
		result.Events = append(result.Events, message("1", "wrong"))
		_, _, err = eventWinner(block, e)
		require.Error(t, err)
		path := filepath.Join(t.TempDir(), "report")
		l, err := openRaces(path, "local")
		require.NoError(t, err)
		row := newRow(Job{tc.kind, e})
		row.Winner = raceWinner{Height: 102, Signer: signer, CommitMS: 1000}
		l.store(row, true)
		require.Nil(t, l.rows[row.ID].Margin)
		row.Winner = raceWinner{}
		row.ReadyMS = 875
		l.store(row, false)
		l, err = openRaces(path, "local")
		require.NoError(t, err)
		require.Equal(t, int64(125), *l.rows[row.ID].Margin)
		row.ReadyMS = 1123
		l.store(row, false)
		require.Equal(t, int64(-123), *l.rows[row.ID].Margin)
	}
}
func TestMeshWaitsForNewHead(t *testing.T) {
	hub := &feedHub{changed: make(chan struct{})}
	publish := func(h int64) {
		hub.publish(ibc.Snapshot{Blocks: []ibc.Clock{{Height: h, Seen: time.Now().UnixMilli()}}})
	}
	publish(11)
	ctx, cancel := context.WithTimeout(context.WithValue(t.Context(), afterHeight{}, int64(11)), time.Second)
	defer cancel()
	go func() { time.Sleep(15 * time.Millisecond); publish(12) }()
	s, err := hub.get(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(12), tipHeight(s))
}
func TestRaceScope(t *testing.T) {
	c := example(t, "phoenix-1")
	c.Routes = c.Routes[:1]
	c.Peers = map[string]string{c.Routes[0].B.Chain: "https://peer:8872"}
	c.Race = &RaceConfig{File: "/data/test", Gas: 1000}
	addr, err := bech32.ConvertAndEncode("terra", make([]byte, 20))
	require.NoError(t, err)
	c.Tx = &tx.Config{ChainID: c.Chain, Address: addr, GasPrice: "0.015uluna", MaxFee: "90000uluna", MaxGas: 6000000}
	_, e := c.validate(false)
	require.NoError(t, e)
	_, e = c.validate(true)
	require.Error(t, e)
	c.Race.VerifyOnly = true
	_, e = c.validate(false)
	require.Error(t, e)
	saved := c.Tx
	c.Tx = nil
	_, e = c.validate(false)
	require.Error(t, e)
	c.Race.Gas = 0
	_, e = c.validate(false)
	require.NoError(t, e)
	_, e = c.validate(true)
	require.Error(t, e)
	c.Tx = saved
	c.Race.VerifyOnly = false
	c.Race.Gas = 1000
	c.Tx.Broadcast = true
	_, e = c.validate(false)
	require.Error(t, e)
}
