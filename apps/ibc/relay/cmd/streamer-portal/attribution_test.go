package main

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPortalMemoClassification(t *testing.T) {
	for _, tc := range []struct {
		memo, software string
		generic        bool
	}{
		{" Hermes v1.10.4+abc ", "Hermes", true},
		{"rly(v2.6.0)", "Go relayer", true},
		{"Custom | go-relayer", "Go relayer", false},
		{"Pledge Streaming - Next gen IBC Relayer", "Streamer", false},
		{"team | Streamer", "Streamer", false},
		{"ts-relayer", "TypeScript relayer", true},
		{"Union Voyager", "Voyager", true},
		{"Early Delivery", "Unknown", false},
		{"Hermes & rly", "Unknown", false},
		{" ", "Unknown", false},
	} {
		_, name, generic := classifyMemo("a", "w", tc.memo)
		require.Equal(t, tc.software, name, tc.memo)
		require.Equal(t, tc.generic, generic, tc.memo)
	}
}

func TestPortalMemoAttribution(t *testing.T) {
	a, err := NewAnalytics([]Feed{{Chain: "a"}, {Chain: "b"}}, "")
	require.NoError(t, err)
	path := packetPath{"a", "b", "channel-1", "channel-2"}
	rev := packetPath{"b", "a", "channel-2", "channel-1"}
	add := func(p packetPath, seq, recv, ack, rm, am string, send int64) {
		k := packetKey{p, seq}
		a.history[k] = savedObservation{Packet: packet{packetKey: k, Send: send, Recv: 9500, Written: 9700, Acknowledged: 9900, RecvSigner: recv, AckSigner: ack, RecvMemo: rm, AckMemo: am}}
	}
	add(path, "1", "w1", "w2", "Team | Hermes", " Team | Hermes ", 9000)
	add(rev, "1", "w2", "w3", "Team | Hermes", "team | Hermes", 9200)
	add(path, "2", "w1", "!", "Team | Hermes", "rly", 0)
	add(path, "3", "", "w2", "rly", " ", 0)
	add(path, "4", "w1", "w2", "w2", "", 0)
	r := a.report(10000, 2400, "", "")
	require.Len(t, r.Groups, 4)
	require.Equal(t, 3, r.Active)
	g := r.Groups[0]
	require.Equal(t, "Team | Hermes", g.Label)
	require.Equal(t, []walletID{{"a", "w2"}, {"b", "w1"}}, g.Wallets)
	require.Equal(t, 3, g.Receive.Count)
	require.Equal(t, 2, g.Receive.Samples)
	require.Equal(t, 400., *g.Receive.Mean)
	require.Equal(t, 1, g.Ack.Count)
	require.Equal(t, 2, r.Groups[1].Ack.Count)
	require.Empty(t, r.Groups[1].Memo)
	require.Len(t, r.Software, 2)
	sw := r.Software[0]
	require.Equal(t, "Hermes", sw.Software)
	require.Equal(t, 3, sw.Receive.Count)
	require.Equal(t, 2, sw.Ack.Count)
	require.Len(t, sw.Paths, 2)
	require.Equal(t, 2, sw.Paths[0].Receive.Count)
	require.Equal(t, 1, r.Chains[0].Software[0].Receive.Count)
	require.Equal(t, 2, r.Chains[1].Groups[0].Receive.Count)
	require.Equal(t, 2, r.Paths[0].Groups[0].Receive.Count)
	require.Equal(t, 3, r.Paths[0].Software[0].count())
	require.Len(t, r.Relayers, 3)
	b, err := json.Marshal(r)
	require.NoError(t, err)
	require.Contains(t, string(b), `"groups":[{"label":"Team | Hermes"`)
	require.Contains(t, string(b), `"software":[{"software":"Hermes"`)
	filtered := a.report(10000, 240, "b", "a")
	require.Len(t, filtered.Groups, 1)
	require.Equal(t, "team | Hermes", filtered.Groups[0].Memo)
	require.Equal(t, 1, filtered.Software[0].Ack.Count)
	require.Zero(t, filtered.Software[0].Receive.Count)
}

func TestPortalEstimatedCompletion(t *testing.T) {
	p := packet{Send: 10, Recv: 20, Written: 30, Acknowledged: 40, RecvEstimated: true}
	p.measure()
	require.Nil(t, p.Receive)
	require.NotNil(t, p.Ack)
	require.NotNil(t, p.Roundtrip)
	p.RecvEstimated, p.AckEstimated = false, true
	p.measure()
	require.NotNil(t, p.Receive)
	require.Nil(t, p.Ack)
	require.Nil(t, p.Roundtrip)
}

func TestActiveRelayersAcrossWallets(t *testing.T) {
	for _, tc := range []struct {
		memo   string
		active int
	}{{"Pledge Streaming - Next gen IBC Relayer", 1}, {"team | hermes 1.2", 1}, {"Hermes v1.12.0", 2}, {"", 2}} {
		var a attribution
		for _, w := range []walletID{{"a", "1"}, {"b", "2"}} {
			for _, m := range []string{tc.memo, ""} {
				k, n, g := classifyMemo(w.Chain, w.Signer, m)
				a.credit(packetPath{}, w, k, n, g, false, nil)
			}
		}
		a.finalize()
		require.Equal(t, tc.active, a.Active)
	}
}
