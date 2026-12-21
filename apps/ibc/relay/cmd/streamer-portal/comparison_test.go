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

func TestDiscoveredRelayStartsPerEnd(t *testing.T) {
	a, e := NewAnalytics([]Feed{{Chain: "a", Slug: "a", Mode: "embedded"}, {Chain: "b", Slug: "b", Mode: "verified external"}}, "")
	require.NoError(t, e)
	route := ibc.Route{A: ibc.End{Chain: "a", Channel: "channel-1"}, B: ibc.End{Chain: "b", Channel: "channel-2"}}
	require.NoError(t, a.setRelayChannels([]relayChannel{{Route: route, StartA: 4000, StartB: 5000}}))
	require.NoError(t, a.setCounterparties([]counterparty{{Local: "a", Channel: route.A.Channel, Remote: "b", RemoteChannel: route.B.Channel}}))
	p := discoveredPath{packetPath: keyOf(route.A, route.B, "").packetPath, SourcePort: "transfer", DestinationPort: "transfer"}
	a.discovery.packets[p] = map[uint64]packetTimes{1: {Recv: 3100, Ack: 4100}, 2: {Recv: 5000, RecvSigner: "abc", RecvMemo: "Streamer"}}
	p.SourcePort = "wasm.other"
	a.discovery.packets[p] = map[uint64]packetTimes{3: {Recv: 6100}}
	for _, id := range []string{"a", "b"} {
		require.False(t, a.report(8000, 8000, "", "").Comparison.Channels[0].Measured)
		h := a.health[id]
		h.discoveryHealth.Height = 2
		a.health[id] = h
	}
	r := a.report(8000, 8000, "", "")
	require.True(t, r.Comparison.Channels[0].Measured)
	require.Equal(t, 3, r.Chains[1].Receive.Count)
	require.Equal(t, 1, r.Comparison.ByChain["b"]["Streamer"].Receive.Count)
	require.Equal(t, 0, r.Comparison.All["Unknown"].Receive.Count)
	require.Equal(t, 1, r.Comparison.All["Unknown"].Ack.Count)
}

func TestRelayGapsAreInformational(t *testing.T) {
	a, err := NewAnalytics([]Feed{{Chain: "a"}, {Chain: "b"}}, "")
	require.NoError(t, err)
	g := relayGap{Chain: "a", Peer: "b", Checked: "2026-12-21", Reason: "expired_client", Client: "07-tendermint-49", Channel: "channel-23", Remote: "channel-88"}
	require.NoError(t, a.setRelayGaps([]relayGap{g}))
	b := a.comparison()
	require.Equal(t, []relayGap{g}, b.Gaps)
	require.Empty(t, b.Channels)
	require.Empty(t, b.ByChain)
	require.Empty(t, b.paths)
	bad := g
	bad.Reason = "no_channel"
	require.Error(t, a.setRelayGaps([]relayGap{bad}))
	bad.Channel, bad.Remote, bad.Client = "", "", ""
	require.NoError(t, a.setRelayGaps([]relayGap{bad}))
	require.NoError(t, a.setRelayChannels([]relayChannel{{Route: ibc.Route{A: ibc.End{Chain: "b", Channel: g.Remote}, B: ibc.End{Chain: "a", Channel: g.Channel}}}}))
	require.Error(t, a.setRelayGaps([]relayGap{g}))
}

func TestContractHintRemainsSeparateFromTransferHistory(t *testing.T) {
	a, err := NewAnalytics([]Feed{{Chain: "a"}, {Chain: "b"}}, "")
	require.NoError(t, err)
	r := ibc.Route{A: ibc.End{Chain: "a", Channel: "channel-26", Port: "wasm.terra1e0mrzy8077druuu42vs0hu7ugguade0cj65dgtauyaw4gsl4kv0qtdf2au"}, B: ibc.End{Chain: "b", Channel: "channel-341"}}
	require.Error(t, a.setRelayChannels([]relayChannel{{Route: r}}))
	require.NoError(t, a.setCounterparties(nil))
	require.NoError(t, a.loadDiscovery())
	h := a.health["a"]
	e := ibc.Event{Kind: ibc.Send, Src: r.A, Dst: r.B, Sequence: "8", Seen: 100, Height: 1}
	s := ibc.Snapshot{Chain: "a", Blocks: []ibc.Clock{{Height: 1, Seen: 100}}, Events: []ibc.Event{e}}
	require.Equal(t, "fresh", a.ingest(s, &h, 100))
	require.Empty(t, a.history)
	require.Len(t, a.discovery.packets, 1)
	for path := range a.discovery.packets {
		require.Equal(t, r.A.Port, path.SourcePort)
		require.Equal(t, "transfer", path.DestinationPort)
	}
}
