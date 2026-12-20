package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/stretchr/testify/require"
)

func TestDiscoveryAggregation(t *testing.T) {
	now := time.Now().UnixMilli()
	feeds := []Feed{{Chain: "src", Slug: "src-test", Name: "Source"}, {Chain: "dst", Name: "Destination"}}
	peers := []counterparty{{Local: "src-test", Channel: "channel-0", Remote: "remote", RemoteChannel: "channel-35", Name: "Remote"}, {Local: "src-test", Channel: "channel-1", Remote: "dst", RemoteChannel: "channel-36"}}
	file := filepath.Join(t.TempDir(), "state.json")
	setup := func() *Analytics {
		a, e := NewAnalytics(feeds, file)
		require.NoError(t, e)
		a.setRoutes([]ibc.Route{{A: ibc.End{Chain: "src", Channel: "channel-2"}, B: ibc.End{Chain: "dst", Channel: "channel-37"}}})
		require.NoError(t, a.setCounterparties(peers))
		require.NoError(t, a.loadDiscovery())
		return a
	}
	a := setup()
	event := func(kind string, ch int, ms int64) ibc.Observation {
		return ibc.Observation{Kind: kind, SrcChannel: fmt.Sprintf("channel-%d", ch), DstChannel: fmt.Sprintf("channel-%d", ch+35), SrcPort: "transfer", DstPort: "transfer", Height: ms, Seen: now - 10000 + ms, Sequence: "42"}
	}
	push := func(chain string, events ...ibc.Observation) {
		d := ibc.Discovery{Chain: chain, Height: 10000, Seen: now, Events: events}
		h := a.health[chain]
		for range 2 {
			require.Equal(t, "fresh", a.ingestDiscovery(d, &h, now))
		}
		a.health[chain] = h
	}
	alternate := event(ibc.Send, 0, 1200)
	alternate.SrcPort = "wasm.contract"
	push("src", event(ibc.Send, 0, 1000), event(ibc.Acknowledge, 0, 7000), event(ibc.Send, 1, 1200), event(ibc.Acknowledge, 1, 8000), event(ibc.Send, 2, 1100), alternate)
	push("dst", event(ibc.Receive, 1, 3200), event(ibc.WriteAck, 1, 3300))
	a.checkpointDiscovery()
	require.False(t, a.discovery.storageError)
	for range 2 {
		report := a.report(now, 3600000, "", "")
		require.Len(t, report.Discovered, 3)
		require.Len(t, report.Paths, 2)
		require.Equal(t, "full", report.Paths[0].Coverage)
		require.Zero(t, report.PacketCount)
		require.Zero(t, report.Total.Ack.Count)
		require.Empty(t, report.Relayers)
		for _, c := range report.Chains {
			if c.Chain == "src" {
				require.Equal(t, 3, c.Sent)
				require.Equal(t, 2, c.Ack.Count)
				require.Equal(t, 1, c.Ack.Samples)
				require.Equal(t, int64(4700), *c.Ack.P50)
				require.Zero(t, c.Receive.Count)
			} else {
				require.Equal(t, int64(2000), *c.Receive.P50)
				require.Zero(t, c.Sent)
				require.Equal(t, 1, c.Series[len(c.Series)-1].Receive.Count)
			}
		}
		for _, p := range report.Discovered {
			require.Equal(t, 1, p.PacketCount)
			require.Equal(t, 1, p.Sent)
			switch p.Destination {
			case "remote":
				require.Equal(t, "Remote", p.DestinationName)
				require.Equal(t, "partial", p.Coverage)
				require.Equal(t, []string{"src"}, p.ObservedOn)
				require.Zero(t, p.Ack.Samples)
				require.Equal(t, 1, p.Ack.Count)
				require.Equal(t, int64(6000), *p.Roundtrip.P50)
			case "unknown":
				require.Equal(t, "wasm.contract", p.SourcePort)
				require.Equal(t, "partial", p.Coverage)
				require.Equal(t, "Unidentified", p.DestinationName)
			case "dst":
				require.Equal(t, "full", p.Coverage)
				require.Equal(t, []string{"src", "dst"}, p.ObservedOn)
				require.Equal(t, int64(2000), *p.Receive.P50)
				require.Equal(t, int64(4700), *p.Ack.P50)
			default:
				t.Fatalf("unknown %v", p)
			}
		}
		require.Len(t, a.report(now, 3600000, "src", "dst").Discovered, 1)
		require.Len(t, a.report(now, 3600000, "dst", "src").Discovered, 0)
		require.Len(t, a.report(now, 1000, "", "").Discovered, 0)
		a = setup()
	}
	a.discovery.cleanup(now + retentionMS)
	require.Empty(t, a.discovery.packets)
	require.Zero(t, a.discovery.count)
	feeds[0].Slug = "a-fork"
	b, e := NewAnalytics(feeds, file)
	require.NoError(t, e)
	require.NoError(t, b.setCounterparties(nil))
	require.Error(t, b.loadDiscovery())
}

func TestDiscoveryInputAndCursor(t *testing.T) {
	now := time.Now().UnixMilli()
	d := ibc.Discovery{Chain: "src", Height: 10, Seen: now, DroppedThrough: 7}
	var mu sync.Mutex
	var after string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		after = r.URL.Query().Get("after")
		_ = json.NewEncoder(w).Encode(d)
	}))
	defer upstream.Close()
	handler, err := bridgeHandler(Bridge{Chain: "src", Observer: upstream.URL, RPC: upstream.URL})
	require.NoError(t, err)
	server := httptest.NewServer(handler)
	defer server.Close()
	f := Feed{Chain: "src", Observations: server.URL + "/ibc/observations"}
	a, e := NewAnalytics([]Feed{f}, "")
	require.NoError(t, e)
	require.NoError(t, a.setCounterparties(nil))
	a.pollDiscovery(t.Context(), f)
	mu.Lock()
	require.Equal(t, "0", after)
	mu.Unlock()
	require.Equal(t, "fresh", a.health["src"].discoveryHealth.Status)
	require.True(t, a.report(now, 3600000, "", "").DiscoveryTruncated)
	mu.Lock()
	d.Events = []ibc.Observation{{Kind: ibc.Receive, Sequence: "0"}}
	d.Height++
	mu.Unlock()
	a.pollDiscovery(t.Context(), f)
	mu.Lock()
	require.Equal(t, "10", after)
	mu.Unlock()
	require.Equal(t, "invalid", a.health["src"].discoveryHealth.Status)
	require.Equal(t, int64(10), a.health["src"].discoveryHealth.Height)
	require.Empty(t, a.discovery.packets)
	for _, query := range []string{"-1", "123&url=extra", "00", ""} {
		require.Equal(t, 400, fetchJSON(t.Context(), server.Client(), server.URL+"/ibc/discovery?after="+query, &ibc.Discovery{}))
	}
}

func TestDiscoveryBridgeResults(t *testing.T) {
	serverDir, clientDir := testIdentities(t)
	var calls atomic.Int32
	now := time.Now().UnixMilli()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/ibc/observations" && r.Method == "GET":
			_ = json.NewEncoder(w).Encode(ibc.Snapshot{Chain: "src", Blocks: []ibc.Clock{{Height: 10, Seen: now}}})
		case r.URL.Path == "/" && r.Method == "POST":
			var req struct {
				Method string
				Params struct{ Height string }
			}
			if json.NewDecoder(r.Body).Decode(&req) != nil || req.Method != "block_results" || req.Params.Height != "10" {
				t.Error("unexpected mesh request")
				http.Error(w, "invalid", 400)
				return
			}
			calls.Add(1)
			fmt.Fprint(w, `{"result":{"height":"10","txs_results":[{"code":0,"events":[{"type":"send_packet","attributes":[{"key":"packet_src_channel","value":"channel-0"},{"key":"packet_dst_channel","value":"channel-141"},{"key":"packet_src_port","value":"transfer"},{"key":"packet_dst_port","value":"transfer"},{"key":"packet_sequence","value":"35"}]}]}]}}`)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	var err error
	srv.TLS, err = transportTLS(serverDir)
	require.NoError(t, err)
	srv.StartTLS()
	defer srv.Close()
	f := Feed{Chain: "src", Observations: srv.URL + "/ibc/observations", TLS: clientDir, BridgeResults: true}
	a, e := NewAnalytics([]Feed{f}, "")
	require.NoError(t, e)
	require.NoError(t, a.setCounterparties(nil))
	for range 2 {
		a.poll(t.Context(), f)
	}
	require.Equal(t, int32(1), calls.Load())
	r := a.report(now, 3600000, "", "")
	require.Len(t, r.Discovered, 1)
	require.Equal(t, 1, r.Discovered[0].Sent)
	require.Equal(t, "fresh", r.Feeds[0].discoveryHealth.Status)
	require.Equal(t, "bridge results", r.Feeds[0].discoveryHealth.Source)
	require.Empty(t, r.Packets)
	f.TLS = ""
	f.Observations = "http://127.0.0.1:8871/ibc/observations"
	_, e = NewAnalytics([]Feed{f}, "")
	require.Error(t, e)
}

func TestDiscoveryGapScopeAndReplay(t *testing.T) {
	now := time.Now().UnixMilli()
	file := filepath.Join(t.TempDir(), "state")
	start := func() *Analytics {
		a, e := NewAnalytics([]Feed{{Chain: "src", Slug: "one", Mode: "verified external"}, {Chain: "dst", Slug: "two"}}, file)
		require.NoError(t, e)
		require.NoError(t, a.setCounterparties(nil))
		require.NoError(t, a.loadDiscovery())
		return a
	}
	a := start()
	h := a.health["src"]
	h.discoveryHealth.Height = 99
	a.ingestDiscovery(ibc.Discovery{Chain: "src", Height: 101, Seen: now, DroppedThrough: 100}, &h, now)
	require.Equal(t, missingClock, a.discovery.repairs["src"][100])
	require.Empty(t, a.discovery.gaps)
	a.ingestDiscovery(ibc.Discovery{Chain: "src", Height: 100 + ibc.MaxBlocks, Seen: now, DroppedThrough: 100}, &h, now)
	require.Empty(t, a.discovery.repairs["src"])
	a.health["src"] = h
	a.checkpointDiscovery()
	a = start()
	r := a.report(now, 3600000, "", "")
	require.True(t, r.DiscoveryTruncated)
	require.Zero(t, r.UnscopedGap)
	require.Equal(t, now, r.Feeds[0].LastGap)
	require.Zero(t, r.Feeds[1].LastGap)
	require.False(t, a.report(now+3600001, 3600000, "", "").DiscoveryTruncated)
}
func TestLegacyDiscoveryGapIsUnattributed(t *testing.T) {
	now := time.Now().UnixMilli()
	file := filepath.Join(t.TempDir(), "state")
	require.NoError(t, (discoveryFile{Dropped: now}).write(file+".discovery"))
	a, e := NewAnalytics([]Feed{{Chain: "src", Slug: "one"}}, file)
	require.NoError(t, e)
	require.NoError(t, a.setCounterparties(nil))
	require.NoError(t, a.loadDiscovery())
	r := a.report(now, 3600000, "", "")
	require.True(t, r.DiscoveryTruncated)
	require.Equal(t, now, r.UnscopedGap)
	require.Zero(t, r.Feeds[0].LastGap)
}
