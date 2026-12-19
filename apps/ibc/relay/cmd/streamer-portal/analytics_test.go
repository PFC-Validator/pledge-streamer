package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/stretchr/testify/require"
)

func TestPortalRollup(t *testing.T) {
	feeds := []Feed{{Chain: "src"}, {Chain: "dst"}, {Chain: "third"}}
	save := filepath.Join(t.TempDir(), "portal.json")
	a, e := NewAnalytics(feeds, save)
	require.NoError(t, e)
	now := time.Now().UnixMilli()
	put := func(kind, seq, dest string, at int64) {
		ev := ibc.Event{Kind: kind, Sequence: seq, Src: ibc.End{Chain: "src", Channel: "channel-1"}, Dst: ibc.End{Chain: dest, Channel: "channel-2"}, Seen: now + at, Height: 10000 + at}
		if dest == "third" {
			ev.Src.Channel = "channel-3"
		}
		a.record(ev, "relayer")
	}
	for range 2 {
		put(ibc.Send, "1", "dst", -4000)
		put(ibc.Receive, "1", "dst", -2800)
		put(ibc.WriteAck, "1", "dst", -2600)
		put(ibc.Acknowledge, "1", "dst", -100)
	}
	put(ibc.Receive, "2", "dst", -300)
	put(ibc.Send, "1", "third", -200)
	put(ibc.Receive, "1", "third", -400)
	put(ibc.Send, "3", "dst", -300)
	put(ibc.Timeout, "3", "dst", -200)
	require.NoError(t, a.save())
	a, e = NewAnalytics(feeds, save)
	require.NoError(t, e)
	r := a.report(now, 3600000, "", "")
	require.Len(t, r.Paths, 2)
	require.Equal(t, 4, r.PacketCount)
	require.Equal(t, 1, r.Total.Timeouts)
	require.Equal(t, 3, r.Total.Receive.Count)
	require.Equal(t, 1, r.Total.Receive.Samples)
	require.Equal(t, int64(1200), *r.Total.Receive.P95)
	require.Equal(t, int64(2500), *r.Total.Ack.P50)
	require.Equal(t, int64(3900), *r.Total.Roundtrip.P50)
	require.Equal(t, 2, r.Chains[1].Receive.Count)
	require.Equal(t, 1, r.Chains[0].Ack.Count)
	require.Equal(t, 3, r.Series[23].Receive.Count)
	require.Equal(t, 0, r.Series[22].Ack.Count)
	require.Nil(t, r.Chains[2].Receive.P95)
	require.Equal(t, 1, a.report(now, 3600000, "src", "third").PacketCount)
	require.NotContains(t, string(r.metrics()), "relayer")
	feeds[0].Slug = "another-fork"
	_, e = NewAnalytics(feeds, save)
	require.Error(t, e)
}

func TestPortalInputs(t *testing.T) {
	for _, target := range []string{"https://reader.example/", "http://reader.example/", "file:///path"} {
		_, e := NewAnalytics([]Feed{{Chain: "src", Observations: target}}, "")
		require.Error(t, e)
	}
	_, e := NewAnalytics([]Feed{{Chain: "src"}, {Chain: "src", Slug: "fork"}}, "")
	require.Error(t, e)
	now := time.Now().UnixMilli()
	s := ibc.Snapshot{Chain: "dst", Blocks: []ibc.Clock{{Height: 33, Seen: now}}, Events: []ibc.Event{{Kind: ibc.Receive, Src: ibc.End{Chain: "src", Channel: "channel-1"}, Dst: ibc.End{Chain: "dst", Channel: "channel-2"}, Sequence: "9", Height: 33, Seen: now}}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/races" {
			_, _ = w.Write([]byte(`{"chain":"dst","mode":"unsigned","races":[{"source":{"chain":"src","channel":"channel-1"},"destination":{"chain":"dst","channel":"channel-2"},"kind":"recv","sequence":"9","winner":{"height":33,"event_signer":"cosmos1aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}}]}`))
			return
		}
		_ = json.NewEncoder(w).Encode(s)
	}))
	defer server.Close()
	f := Feed{Chain: "dst", Observations: server.URL + "/ibc/observations", Races: []string{server.URL + "/races"}}
	a, e := NewAnalytics([]Feed{f, {Chain: "src"}}, "")
	require.NoError(t, e)
	a.poll(t.Context(), f)
	w := httptest.NewRecorder()
	a.ServeHTTP(w, httptest.NewRequest("GET", "/api/stats?window=24h", nil))
	require.Equal(t, 200, w.Code)
	require.False(t, strings.Contains(w.Body.String(), server.URL))
	var v analyticsReport
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &v))
	require.Equal(t, "fresh", v.Feeds[0].Status)
	require.Equal(t, 1, v.Feeds[0].RaceReady)
	require.Equal(t, "src", v.Paths[0].Source)
	require.Equal(t, 1, v.Relayers[0].Receive.Count)
	require.Equal(t, 1, v.Paths[0].Relayers[0].Receive.Count)
	require.Equal(t, 1, v.Total.Receive.Count)
	require.Zero(t, v.Total.Receive.Samples)
	require.Nil(t, v.Packets[0].Receive)
	require.Equal(t, "stale", a.report(now+31000, 3600000, "", "").Feeds[0].Status)
	h := a.health["dst"]
	s.Events[0].Seen++
	require.Equal(t, "invalid", a.ingest(s, &h, now))
	s.Events[0].Seen--
	s.Chain = "src"
	require.Equal(t, "invalid", a.ingest(s, &h, now))
	h = a.health["src"]
	require.Equal(t, "invalid", a.ingest(s, &h, now))
	s.Events[0].Kind = ibc.Acknowledge
	require.Equal(t, "fresh", a.ingest(s, &h, now))
	require.Equal(t, 1, a.report(now, 3600000, "", "").Total.Ack.Count)
}

func TestPortalIdlePathsAndWindowEdges(t *testing.T) {
	a, err := NewAnalytics([]Feed{{Chain: "source"}, {Chain: "dest"}}, "")
	require.NoError(t, err)
	path := ibc.Route{A: ibc.End{Chain: "source", Channel: "channel-7"}, B: ibc.End{Chain: "dest", Channel: "channel-2"}}
	a.setRoutes([]ibc.Route{path})
	now := time.Now().UnixMilli()
	a.record(ibc.Event{Kind: ibc.Send, Src: path.A, Dst: path.B, Sequence: "2", Height: 70, Seen: now - 3600100}, "")
	a.record(ibc.Event{Kind: ibc.Receive, Src: path.A, Dst: path.B, Sequence: "2", Height: 90, Seen: now - 3599900}, "")
	r := a.report(now, 3600000, "", "")
	require.Len(t, r.Paths, 2)
	require.Zero(t, r.Total.Sent)
	require.Equal(t, 1, r.Series[0].Receive.Count)
	require.Equal(t, int64(200), *r.Total.Receive.P50)
	require.Empty(t, a.report(now, 3600000, "dest", "source").Packets)
	for _, path := range []string{"/api/stats?source=untrusted", "/api/stats?window=2h", "/api/stats?source=dest&destination=dest"} {
		w := httptest.NewRecorder()
		a.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		require.Equal(t, 400, w.Code)
	}
}
