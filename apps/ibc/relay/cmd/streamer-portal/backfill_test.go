package main

import (
	"encoding/json"
	"fmt"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

func TestBackfillOnlyIndexedWinner(t *testing.T) {
	a, e := NewAnalytics([]Feed{{Chain: "src"}, {Chain: "dst"}}, "")
	require.NoError(t, e)
	src, dst := ibc.End{Chain: "src", Channel: "channel-1"}, ibc.End{Chain: "dst", Channel: "channel-2"}
	a.setRoutes([]ibc.Route{{A: src, B: dst}})
	now := time.Now().UnixMilli()
	var in raceInput
	require.NoError(t, json.Unmarshal([]byte(fmt.Sprintf(`{"chain":"dst","mode":"unsigned","races":[{"source":{"chain":"src","channel":"channel-1"},"destination":{"chain":"dst","channel":"channel-2"},"kind":"recv","sequence":"9","winner":{"height":33,"tx_index":0,"estimated_commit_ms":%d,"event_signer":"cosmos1aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","relay_memo":"Hermes"}}]}`, now-50)), &in))
	in.Rows[0].Winner.Gap = "missing"
	a.backfill(in)
	require.Empty(t, a.history)
	in.Rows[0].Winner.Gap = ""
	a.backfill(in)
	a.race(in)
	a.record(ibc.Event{Kind: ibc.Send, Src: src, Dst: dst, Height: 16, Seen: now - 200, Sequence: "9"}, "")
	r := a.report(now, 3600000, "", "")
	require.Equal(t, 1, r.Total.Receive.Count)
	require.Equal(t, 0, r.Total.Receive.Samples)
	require.True(t, r.Packets[0].RecvEstimated)
	require.Len(t, r.Relayers, 1)
	a.record(ibc.Event{Kind: ibc.Receive, Src: src, Dst: dst, Height: 33, Seen: now - 70, Sequence: "9"}, "")
	a.backfill(in)
	r = a.report(now, 3600000, "", "")
	require.False(t, r.Packets[0].RecvEstimated)
	require.Equal(t, int64(130), *r.Packets[0].Receive)
}
