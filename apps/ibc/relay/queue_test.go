package relay

import (
	"crypto/tls"
	"crypto/x509"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/stretchr/testify/require"
)

func TestTimeoutCoverage(t *testing.T) {
	l, r, j := timeoutJournal(t)
	cfg := example(t, "phoenix-1")
	other := cfg.Routes[1]
	cfg.TimeoutLimits = map[string]int{r.A.Channel: 2}
	_, err := cfg.validate(false)
	require.NoError(t, err)
	l.configureQueue(cfg)
	send := func(n int) ibc.Event { e := j.Hint; e.Sequence = strconv.Itoa(n); return e }
	observe := func(events ...ibc.Event) error { return l.observeSends(cfg.Routes, ibc.Snapshot{Events: events}) }
	require.NoError(t, observe(send(1), send(2)))
	healthy := send(1)
	healthy.Src, healthy.Dst = other.A, other.B
	require.ErrorIs(t, observe(send(3), send(4), healthy), errQueueFull)
	require.Contains(t, l.Queue, Job{"timeout", healthy}.id())
	require.NoError(t, l.lock.Close())
	reopened, err := openLedger(l.file, l.Chain, l.Account, l.limit)
	require.NoError(t, err)
	defer reopened.lock.Close()
	l = reopened
	l.configureQueue(cfg)
	scrape := func() string {
		h := workerHandler(nil, nil, false, l)
		req := httptest.NewRequest("GET", "https://mesh/metrics", nil)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		require.Equal(t, 403, w.Code)
		req.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{}}}
		w = httptest.NewRecorder()
		h.ServeHTTP(w, req)
		require.Equal(t, 200, w.Code)
		return w.Body.String()
	}
	require.Contains(t, scrape(), `streamer_ibc_timeout_first_pending_sequence{worker="phoenix-1",channel="channel-1"} 3`)
	received := send(1)
	received.Kind = ibc.Receive
	_, err = l.track(r, ibc.Snapshot{}, ibc.Snapshot{Events: []ibc.Event{received}}, nil)
	require.NoError(t, err)
	require.ErrorIs(t, observe(send(3), send(4)), errQueueFull)
	require.Contains(t, l.Queue, Job{"timeout", send(3)}.id())
	window := make([]ibc.Event, ibc.MaxEvents)
	for i := range window {
		window[i] = send(i + 5)
	}
	require.ErrorIs(t, observe(window...), errQueueFull)
	require.ErrorIs(t, observe(window...), errQueueFull)
	require.Equal(t, uint64(1), l.Coverage[r.A.Channel].Missing)
	body := scrape()
	require.Contains(t, body, `streamer_ibc_timeout_first_missing_sequence{worker="phoenix-1",channel="channel-1"} 4`)
	require.Contains(t, body, `streamer_ibc_timeout_recovered_total{worker="phoenix-1",channel="channel-1"} 1`)
	require.Contains(t, body, `streamer_ibc_queue_depth{worker="phoenix-1",kind="timeout"} 3`)
}

func TestMixedAdmission(t *testing.T) {
	l, r, j := timeoutJournal(t)
	l.limits = map[string]int{r.A.Channel: 1}
	recv := Job{"recv", ibc.Event{Src: r.B, Dst: r.A, Height: 1, Sequence: "1", Kind: ibc.Send}}
	ack := Job{"ack", j.Hint}
	ack.Hint.Kind = ibc.WriteAck
	overflow := j
	overflow.Hint.Sequence = "13"
	c, err := l.enqueue([]Job{j, overflow, recv, ack})
	require.Len(t, c.Added, 3)
	require.ErrorIs(t, err, errQueueFull)
	require.Contains(t, l.Queue, recv.id())
	require.Contains(t, l.Queue, ack.id())
	require.NotContains(t, l.Queue, overflow.id())
}

func TestRejectedReceiptClosesGap(t *testing.T) {
	l, r, j := timeoutJournal(t)
	l.limits = map[string]int{r.A.Channel: 1}
	next := j.Hint
	next.Sequence = "13"
	local := ibc.Snapshot{Events: []ibc.Event{j.Hint, next}}
	routes := []ibc.Route{r}
	require.ErrorIs(t, l.observeSends(routes, local), errQueueFull)
	next.Kind = ibc.WriteAck
	_, err := l.track(r, local, ibc.Snapshot{Events: []ibc.Event{next}}, nil)
	require.NoError(t, err)
	require.NoError(t, l.observeSends(routes, local))
	require.NoError(t, l.observeSends(routes, ibc.Snapshot{}))
	require.Empty(t, l.Coverage[r.A.Channel].Pending)
	require.Zero(t, l.Coverage[r.A.Channel].Missing)
}

func TestTimeoutLimits(t *testing.T) {
	cfg := example(t, "phoenix-1")
	for _, limits := range []map[string]int{{"channel-1": 0}, {"channel-1": maxJobs + 1}, {"channel-999": 1}} {
		cfg.TimeoutLimits = limits
		_, err := cfg.validate(false)
		require.Error(t, err)
	}
}
