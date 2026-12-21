package main

import (
	"encoding/json"
	"fmt"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/stretchr/testify/require"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const signerA = "osmo1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqmcn030"
const signerB = "osmo1aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func relayResult(kind, port, seq, idx, w string) string {
	action := "MsgRecvPacket"
	if kind == ibc.Acknowledge {
		action = "MsgAcknowledgement"
	}
	return fmt.Sprintf(`{"type":"message","attributes":[{"key":"action","value":"/ibc.core.channel.v1.%s"},{"key":"sender","value":"%s"},{"key":"msg_index","value":"%s"}]},
 {"type":"%s","attributes":[{"key":"msg_index","value":"%s"},{"key":"packet_src_channel","value":"channel-1"},{"key":"packet_dst_channel","value":"channel-5"},{"key":"packet_sequence","value":"%s"},{"key":"packet_src_port","value":"%s"},{"key":"packet_dst_port","value":"transfer"}]}`, action, w, idx, kind, idx, seq, port)
}
func outcomes(events string) []byte {
	return []byte(`{"height":"10","txs_results":[{"code":0,"events":[` + events + `]}, {"code":2,"events":[` + events + `]}]}`)
}
func TestExactMessageSigners(t *testing.T) {
	first := relayResult(ibc.Receive, "transfer", "1", "0", signerA)
	second := relayResult(ibc.Acknowledge, "transfer", "1", "1", signerB)
	third := relayResult(ibc.Receive, "wasm.contract", "1", "2", signerB)
	raw := outcomes(strings.Join([]string{first, second, third}, ","))
	_, ok := outcomeSigners(raw, 11)
	require.False(t, ok)
	w, ok := outcomeSigners(raw, 10)
	require.True(t, ok)
	require.Len(t, w, 3)
	key := legKey{ibc.Receive, "transfer", "channel-1", "transfer", "channel-5", "1"}
	require.Equal(t, signerA, w[key])
	other := key
	other.SP = "wasm.contract"
	require.Equal(t, signerB, w[other])
	other = key
	other.Kind = ibc.Acknowledge
	require.Equal(t, signerB, w[other])
	for _, bad := range []string{first + "," + first, strings.Replace(first, "MsgRecvPacket", "MsgTransfer", 1), strings.Replace(first, "msg_index", "other", 1), strings.Replace(first, `"value":"0"`, `"value":"1"`, 1), first + "," + relayResult(ibc.Receive, "transfer", "2", "0", signerB)} {
		w, _ = outcomeSigners(outcomes(bad), 10)
		require.Empty(t, w[key])
	}
}
func TestRepairAndAttributionSurviveRestart(t *testing.T) {
	now := time.Now().UnixMilli()
	feeds := []Feed{{Chain: "src"}, {Chain: "dst"}}
	file := filepath.Join(t.TempDir(), "state")
	start := func() *Analytics {
		a, err := NewAnalytics(feeds, file)
		require.NoError(t, err)
		a.setRoutes([]ibc.Route{{A: ibc.End{Chain: "src", Channel: "channel-1"}, B: ibc.End{Chain: "dst", Channel: "channel-5"}}})
		require.NoError(t, a.setCounterparties(nil))
		require.NoError(t, a.loadDiscovery())
		a.owners = directory{{"dst", signerB}: {"id", "Example", "SmartStake"}}
		return a
	}
	a := start()
	h := a.health["dst"]
	h.discoveryHealth.Height = 9
	snap := ibc.Snapshot{Chain: "dst", Blocks: []ibc.Clock{{Height: 10, Seen: now - 1}}, Events: []ibc.Event{
		{Kind: ibc.Receive, Height: 10, Seen: now - 1, Sequence: "1", Src: ibc.End{Chain: "src", Channel: "channel-1"}, Dst: ibc.End{Chain: "dst", Channel: "channel-5"}}}}
	require.Equal(t, "fresh", a.ingest(snap, &h, now))
	require.Equal(t, "fresh", a.ingestDiscovery(ibc.Discovery{Chain: "dst", Height: 10, Seen: now - 1, DroppedThrough: 10}, &h, now))
	a.health["dst"] = h
	require.True(t, a.report(now, 60000, "", "").DiscoveryTruncated)
	a.checkpointDiscovery()
	require.NoError(t, a.save())
	a = start()
	raw := outcomes(relayResult(ibc.Receive, "transfer", "1", "0", signerA) + "," + relayResult(ibc.Receive, "wasm.contract", "1", "1", signerB))
	require.Contains(t, a.discovery.repairs["dst"], int64(10))
	require.True(t, a.repair("dst", 10, now-1, raw))
	w, _ := outcomeSigners(raw, 10)
	require.Zero(t, a.creditBlock("src", 10, w))
	require.Zero(t, a.creditBlock("dst", 11, w))
	require.Equal(t, 2, a.creditBlock("dst", 10, w))
	require.Zero(t, a.creditBlock("dst", 10, w))
	require.NoError(t, a.save())
	a.checkpointDiscovery()
	a = start()
	r := a.report(now, 60000, "", "")
	require.False(t, r.DiscoveryTruncated)
	require.Len(t, r.Discovered, 1)
	require.Len(t, r.Discovered[0].Operators, 1)
	require.Equal(t, "Example", r.Discovered[0].Operators[0].Name)
	require.Len(t, r.Relayers, 2)
	require.Len(t, r.Chains[1].Relayers, 2)
	require.Equal(t, 2, r.Chains[1].Receive.Count)
	require.Equal(t, 1, r.Total.Receive.Count)
	require.Equal(t, 2, r.Software[0].Receive.Count)
	require.Len(t, r.Software[0].Paths, 2)
	require.Equal(t, "Unknown", r.Software[0].Software)
	b, err := json.Marshal(r)
	require.NoError(t, err)
	require.NotContains(t, string(b), "packet_sequence")
}
func TestPreviouslyHiddenPairedRoute(t *testing.T) {
	now := time.Now().UnixMilli()
	a, _ := NewAnalytics([]Feed{{Chain: "src"}, {Chain: "dst"}}, "")
	a.setRoutes([]ibc.Route{{A: ibc.End{Chain: "src", Channel: "channel-2"}, B: ibc.End{Chain: "dst", Channel: "channel-3"}}})
	require.NoError(t, a.setCounterparties([]counterparty{{Local: "src", Channel: "channel-1", Remote: "dst", RemoteChannel: "channel-5"}}))
	e := ibc.Event{Kind: ibc.Receive, Height: 10, Seen: now - 1, Sequence: "1", Src: ibc.End{Chain: "src", Channel: "channel-1"}, Dst: ibc.End{Chain: "dst", Channel: "channel-5"}}
	h := a.health["dst"]
	s := ibc.Snapshot{Chain: "dst", Blocks: []ibc.Clock{{Height: 10, Seen: now - 1}}, Events: []ibc.Event{e}}
	require.Equal(t, "fresh", a.ingest(s, &h, now))
	a.pairedEvent("dst", e)
	require.Empty(t, a.history)
	w, _ := outcomeSigners(outcomes(relayResult(ibc.Receive, "transfer", "1", "0", signerA)), 10)
	require.Equal(t, 1, a.creditBlock("dst", 10, w))
	r := a.report(now, 60000, "", "")
	require.Len(t, r.Discovered, 1)
	require.Equal(t, 1, r.Discovered[0].Receive.Count)
	require.Equal(t, 1, r.Discovered[0].Active)
	require.Equal(t, 0, r.PacketCount)
}

func TestLegacyRecoveryRequiresExactOutcome(t *testing.T) {
	now := time.Now().UnixMilli()
	a, _ := NewAnalytics([]Feed{{Chain: "dst"}}, "")
	require.NoError(t, a.setCounterparties(nil))
	k := legKey{ibc.Receive, "transfer", "channel-1", "transfer", "channel-5", "1"}
	at := now - 4000
	a.storeEvent("dst", ibc.Observation{Kind: k.Kind, SrcPort: k.SP, DstPort: k.DP, SrcChannel: k.SC, DstChannel: k.DC, Sequence: k.Sequence, Seen: at})
	a.discovery.clocks["dst"] = []ibc.Clock{{Height: 5, Seen: now - 8000}, {Height: 13, Seen: now}}
	jobs := a.legacyJobs("dst", now)
	require.Len(t, jobs, 1)
	require.EqualValues(t, 9, jobs[0].guess)
	read := func(method string, h int64) []byte {
		if method == "commit" {
			return []byte(fmt.Sprintf(`{"signed_header":{"header":{"height":"%d","chain_id":"dst","time":"%s"}}}`, h, time.UnixMilli(at-1000).UTC().Format(time.RFC3339Nano)))
		}
		if h == 9 {
			return []byte(`{"height":"9","txs_results":[]}`)
		}
		return outcomes(relayResult(ibc.Receive, "transfer", "1", "0", signerA))
	}
	wrong, _ := jobs[0].locate("other", read)
	require.Zero(t, wrong)
	h, w := jobs[0].locate("dst", read)
	require.EqualValues(t, 10, h)
	require.Equal(t, signerA, w[k])
	require.Zero(t, a.creditAt("dst", h, w, at+1))
	require.Equal(t, 1, a.creditAt("dst", h, w, at))
	require.Empty(t, a.legacyJobs("dst", now))
	require.Zero(t, a.creditAt("dst", h, w, at))
	require.Equal(t, signerA, a.report(now, 60000, "", "").Relayers[0].Signer)
}

func TestReaderRestartAndExternalHistoryBound(t *testing.T) {
	now := time.Now()
	a, _ := NewAnalytics([]Feed{{Chain: "dst"}}, "")
	require.NoError(t, a.setCounterparties(nil))
	h := a.health["dst"]
	h.Status = "fresh"
	h.Mode = "embedded"
	h.Height = 3000
	a.health["dst"] = h
	a.bridgeGap("dst", 9, 10, now.UnixMilli())
	jobs := a.work("dst", map[int64]retry{}, now)
	require.Len(t, jobs, 1)
	require.True(t, jobs[0].missingClock)
	raw := outcomes(relayResult(ibc.Receive, "transfer", "1", "0", signerB))
	require.True(t, a.replay("dst", 10, now.UnixMilli()-1, raw, true))
	w, _ := outcomeSigners(raw, 10)
	require.Equal(t, 1, a.creditBlock("dst", 10, w))
	r := a.report(now.UnixMilli(), 60000, "", "")
	require.Equal(t, 1, r.Discovered[0].Estimated)
	require.Equal(t, 0, r.Discovered[0].Receive.Samples)
	require.Equal(t, 1, r.Discovered[0].Receive.Count)
	require.Empty(t, a.discovery.repairs["dst"])
	h.Mode = "verified external"
	a.health["dst"] = h
	a.storeEvent("dst", ibc.Observation{Kind: ibc.Receive, SrcPort: "transfer", DstPort: "transfer", SrcChannel: "channel-2", DstChannel: "channel-1", Sequence: "2", Seen: now.UnixMilli() - 1, Height: 100})
	require.Empty(t, a.work("dst", map[int64]retry{}, now))
}

func TestDelayedEmbeddedLegacyArrival(t *testing.T) {
	k := legKey{ibc.Receive, "transfer", "channel-1", "transfer", "channel-5", "1"}
	at := time.Now().UnixMilli()
	j := legacyJob{at: at, guess: 15, period: 1000, keys: map[legKey]bool{k: true}}
	h, w := j.locate("dst", func(method string, h int64) []byte {
		if method == "commit" {
			return []byte(fmt.Sprintf(`{"signed_header":{"header":{"height":"%d","chain_id":"dst","time":"%s"}}}`, h, time.UnixMilli(at+1000*(h-16)).UTC().Format(time.RFC3339Nano)))
		}
		if h == 10 {
			return outcomes(relayResult(ibc.Receive, "transfer", "1", "0", signerA))
		}
		return []byte(fmt.Sprintf(`{"height":"%d","txs_results":[]}`, h))
	})
	require.EqualValues(t, 10, h)
	require.Equal(t, signerA, w[k])
}
