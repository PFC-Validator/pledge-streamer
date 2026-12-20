package relay

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/stretchr/testify/require"
)

func TestDiscoveryWaitsForPublication(t *testing.T) {
	observer, e := ibc.NewUnpaired("source")
	require.NoError(t, e)
	now := time.Now()
	observer.Observe("source", 10, "rpc", now, []byte(`{"height":"10","txs_results":[]}`))
	o := onlyReader{cfg: Config{IBCOnly: &IBCOnly{}}, observer: observer, status: onlyStatus{Height: 10, Time: now, ProofHeight: 9}}
	get := func(query string) int {
		w := httptest.NewRecorder()
		o.discovery(w, httptest.NewRequest("GET", "/ibc/discovery"+query, nil))
		return w.Code
	}
	require.Equal(t, 503, get(""))
	o.status.Height = 11
	require.Equal(t, 200, get("?after=9"))
	require.Equal(t, 400, get("?after=-1"))
	o.cfg.IBCOnly = &IBCOnly{ProofOnly: true}
	require.Equal(t, 503, get(""))
}
