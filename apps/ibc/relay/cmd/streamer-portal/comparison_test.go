package main

import (
	"strconv"
	"testing"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/stretchr/testify/require"
)

func TestComparisonScope(t *testing.T) {
	a, err := NewAnalytics([]Feed{{Chain: "a", Slug: "fork-a", Mode: "embedded"}, {Chain: "b", Mode: "verified external"}, {Chain: "c"}}, "")
	require.NoError(t, err)
	ab := ibc.Route{A: ibc.End{Chain: "a", Channel: "channel-4"}, B: ibc.End{Chain: "b", Channel: "channel-8"}}
	cd := ibc.Route{A: ibc.End{Chain: "a", Channel: "channel-5"}, B: ibc.End{Chain: "b", Channel: "channel-9"}}
	gap := ibc.Route{A: ibc.End{Chain: "a", Channel: "channel-7"}, B: ibc.End{Chain: "c", Channel: "channel-8"}}
	a.setRoutes([]ibc.Route{ab, cd})
	require.Nil(t, a.report(10000, 8000, "", "").Comparison)
	require.Error(t, a.setRelayChannels([]relayChannel{{Route: ab}, {Route: ibc.Route{A: ab.B, B: ab.A}}}))
	require.Error(t, a.setRelayChannels([]relayChannel{{Route: ab, RelayOn: "c"}}))
	require.NoError(t, a.setRelayChannels([]relayChannel{{Route: ab}, {Route: gap, RelayOn: "a"}}))
	insert := func(p packet) { a.history[p.packetKey] = savedObservation{Packet: p} }
	for i := 1; i <= 510; i++ {
		insert(packet{packetKey: keyOf(ab.A, ab.B, strconv.Itoa(i)), Send: 3000, Recv: 3000 + int64(i), RecvSigner: "r", RecvMemo: "Streamer", Written: 5000, Acknowledged: 5500, AckSigner: "h", AckMemo: "Hermes"})
	}
	insert(packet{packetKey: keyOf(cd.A, cd.B, "1"), Send: 3000, Recv: 7000, RecvSigner: "r", RecvMemo: "Streamer"})
	insert(packet{packetKey: keyOf(ab.B, ab.A, "1"), Send: 3000, Recv: 8000, RecvSigner: "s", RecvMemo: "Streamer", Written: 8200, Acknowledged: 8400})
	insert(packet{packetKey: keyOf(ab.B, ab.A, "2"), Send: 3000, Recv: 6000, RecvSigner: "s", RecvMemo: "Streamer", RecvEstimated: true})
	insert(packet{packetKey: keyOf(ab.A, ab.B, "511"), Recv: 2000, Written: 2000, Acknowledged: 3000, AckSigner: "x", AckMemo: "Streamer"})
	rep := a.report(10000, 8000, "", "")
	require.Len(t, rep.Packets, 500)
	b := rep.Comparison
	require.Len(t, b.Channels, 2)
	require.False(t, b.Channels[1].Measured)
	require.True(t, b.Channels[0].Measured)
	require.Equal(t, 512, b.All["Streamer"].Receive.Count)
	require.Equal(t, 511, b.All["Streamer"].Receive.Samples)
	require.EqualValues(t, 256, *b.Channels[0].Both["Streamer"].Receive.P50)
	require.EqualValues(t, 486, *b.All["Streamer"].Receive.P95)
	require.Equal(t, 510, b.Channels[0].Forward["Hermes"].Ack.Count)
	require.Equal(t, 1, b.All["Unknown"].Ack.Count)
	require.Equal(t, 1, b.All["Streamer"].Ack.Count)
	require.Nil(t, a.report(10000, 8000, "a", "b").Comparison)
	require.NoError(t, a.setRelayChannels([]relayChannel{{Route: ab, RelayOn: "a"}}))
	one := a.report(10000, 8000, "", "").Comparison.All
	require.Equal(t, 2, one["Streamer"].Receive.Count)
	require.Equal(t, 510, one["Hermes"].Ack.Count)
	require.Nil(t, one["Unknown"])
}
