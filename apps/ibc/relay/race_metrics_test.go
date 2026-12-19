package relay

import (
	"github.com/stretchr/testify/require"
	"net/http/httptest"
	"testing"
	"time"
)

func TestRaceListen(t *testing.T) {
	require.Equal(t, "127.0.0.1:8873", RaceConfig{}.address())
	for _, addr := range []string{"", "127.0.0.1:8883", "127.0.0.1:65535"} {
		require.True(t, RaceConfig{Listen: addr}.validAddress())
	}
	for _, addr := range []string{":8883", "0.0.0.0:8883", "localhost:8883", "127.0.0.1:0", "127.0.0.1:80", "127.0.0.1:65536"} {
		require.False(t, RaceConfig{Listen: addr}.validAddress())
	}
}

func TestRaceMetrics(t *testing.T) {
	l, e := openRaces(t.TempDir()+"/history", "osmosis-1")
	require.NoError(t, e)
	l.heads["osmosis-1"] = 21
	l.observed["osmosis-1"] = time.Now().UnixMilli()
	l.heads["secret-4"] = 20
	l.rows["a"] = RaceRow{Kind: "recv", ProofMS: 1, ReadyMS: 124, Status: "simulated", Winner: raceWinner{Height: 10, Signer: "private-signer"}}
	l.rows["b"] = RaceRow{Kind: "ack", Status: "failed", Error: "sensitive error"}
	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/metrics", nil)
	l.ServeHTTP(w, r)
	body := w.Body.String()
	require.Contains(t, body, `streamer_ibc_race_proof_to_simulation_p95_seconds{worker="osmosis-1",leg="recv"} 0.123`)
	require.Contains(t, body, `streamer_ibc_race_feed_fresh{worker="osmosis-1",chain="secret-4"} 0`)
	require.Contains(t, body, `streamer_ibc_race_window_failed{worker="osmosis-1",leg="ack"} 1`)
	require.NotContains(t, body, "private-signer")
	require.NotContains(t, body, "sensitive")
	require.NotContains(t, body, `p95_seconds{worker="osmosis-1",leg="ack"}`)
	r.Header.Set("Origin", "https://example.org")
	w = httptest.NewRecorder()
	l.ServeHTTP(w, r)
	require.Equal(t, 404, w.Code)
}
