package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/stretchr/testify/require"
)

func TestSharePageIdentity(t *testing.T) {
	mux := http.NewServeMux()
	require.NoError(t, chainPages(mux, []Feed{{Chain: "net-1", Slug: "fork"}}, []WalletChain{{ID: "net-1", Name: "A & <B>"}}, "testnet", false))
	for _, path := range []string{"/chains/fork?leg=ack", "/chains/net-1", "/chains/other", "/chains/fork/file"} {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if path != "/chains/fork?leg=ack" {
			require.Equal(t, 404, w.Code)
			continue
		}
		require.Equal(t, 200, w.Code)
		require.Contains(t, w.Body.String(), `data-report="net-1"`)
		require.Contains(t, w.Body.String(), `property="og:title" content="A &amp; &lt;B&gt; IBC performance`)
		require.Contains(t, w.Body.String(), "testnet")
	}
}

func TestTransferComparisonsByExecutionChain(t *testing.T) {
	a, err := NewAnalytics([]Feed{{Chain: "a", Slug: "fork-a", Mode: "embedded"}, {Chain: "b", Mode: "verified external"}, {Chain: "c"}}, "")
	require.NoError(t, err)
	ab := ibc.Route{A: ibc.End{Chain: "a", Channel: "channel-4"}, B: ibc.End{Chain: "b", Channel: "channel-8"}}
	ac := ibc.Route{A: ibc.End{Chain: "a", Channel: "channel-5"}, B: ibc.End{Chain: "c", Channel: "channel-9"}}
	a.setRoutes([]ibc.Route{ab, ac})
	require.NoError(t, a.setCounterparties(nil))
	require.NoError(t, a.setRelayChannels([]relayChannel{{Route: ab}, {Route: ac, RelayOn: "a"}}))
	for _, r := range []ibc.Route{ab, ac} {
		k := keyOf(r.A, r.B, "1")
		a.history[k] = savedObservation{Packet: packet{packetKey: k, Send: 3000, Recv: 3600, RecvSigner: "x", RecvMemo: "Hermes", Written: 4000, Acknowledged: 4650, AckSigner: "y", AckMemo: "Streamer"}}
		k = keyOf(r.B, r.A, "1")
		a.history[k] = savedObservation{Packet: packet{packetKey: k, Send: 3000, Recv: 3800}}
	}
	p := discoveredPath{packetPath: packetPath{"other", "a", "channel-3", "channel-1"}, SourcePort: "transfer", DestinationPort: "transfer"}
	a.discovery.packets[p] = map[uint64]packetTimes{1: {Recv: 3000, RecvSigner: "z", RecvMemo: "Hermes"}, 2: {Recv: 3200}}
	p.SourcePort = "wasm.contract"
	a.discovery.packets[p] = map[uint64]packetTimes{3: {Recv: 3600, RecvSigner: "t", RecvMemo: "Hermes"}}
	p.SourcePort = "custom"
	a.discovery.packets[p] = map[uint64]packetTimes{4: {Recv: 3900, RecvSigner: "!"}}
	rep := a.report(10000, 8000, "", "")
	ch := rep.Chains[0]
	require.Equal(t, 6, ch.Receive.Count)
	require.Equal(t, 4, ch.Market["Unknown"].Receive.Count)
	require.Equal(t, 2, ch.Market["Unknown"].Receive.Samples)
	require.Equal(t, 2, ch.Market["Hermes"].Receive.Count)
	require.Equal(t, 2, ch.Market["Streamer"].Ack.Count)
	require.EqualValues(t, 650, *ch.Market["Streamer"].Ack.P50)
	require.Equal(t, 1, ch.Contracts["Hermes"].Receive.Count)
	require.Equal(t, 0, ch.Contracts["Hermes"].Receive.Samples)
	require.Equal(t, 1, ch.Transfers["Hermes"].Receive.Count)
	require.Equal(t, 0, ch.Transfers["Hermes"].Receive.Samples)
	require.Equal(t, 3, ch.Transfers["Unknown"].Receive.Count)
	require.Equal(t, 2, ch.Transfers["Unknown"].Receive.Samples)
	require.Equal(t, 2, ch.Transfers["Streamer"].Ack.Count)
	sw := rep.Comparison.ByChain
	require.Equal(t, 2, sw["a"]["Unknown"].Receive.Count)
	require.Equal(t, 2, sw["a"]["Streamer"].Ack.Count)
	require.EqualValues(t, 650, *sw["a"]["Streamer"].Ack.P50)
	require.Equal(t, 1, sw["b"]["Hermes"].Receive.Count)
	require.Nil(t, sw["c"])
	require.Equal(t, 1, rep.Chains[2].Transfers["Hermes"].Receive.Count)
}
