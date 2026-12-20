package main

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/stretchr/testify/require"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestLocalDiscoveryBounded(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Method string
			Params struct{ Height string }
		}
		if json.NewDecoder(r.Body).Decode(&req) != nil {
			http.Error(w, "bad", 400)
			return
		}
		switch req.Method {
		case "status":
			fmt.Fprint(w, `{"result":{"node_info":{"network":"chain"}}}`)
		case "block_results":
			if req.Params.Height == "35" {
				http.Error(w, "missing", 503)
				return
			}
			fmt.Fprintf(w, `{"result":{"height":"%s","txs_results":[{"code":0,"events":[{"type":"send_packet","attributes":[{"key":"packet_src_channel","value":"channel-17"},{"key":"packet_dst_channel","value":"channel-2"},{"key":"packet_src_port","value":"transfer"},{"key":"packet_dst_port","value":"transfer"},{"key":"packet_sequence","value":"%s"}]}]}]}}`, req.Params.Height, req.Params.Height)
		default:
			t.Error(req.Method)
		}
	}))
	defer s.Close()
	var clocks []ibc.Clock
	for i := int64(1); i <= 40; i++ {
		clocks = append(clocks, ibc.Clock{Height: i, Seen: i})
	}
	for _, id := range []string{"chain", "other"} {
		d, e := newLocalDiscovery(id, s.URL, s.Client())
		require.NoError(t, e)
		for range 2 {
			d.read(context.Background(), ibc.Snapshot{Chain: id, Blocks: clocks})
		}
		x := d.obs.Discovery(0)
		if id == "other" {
			require.Zero(t, x.Height)
			continue
		}
		require.Len(t, x.Events, 31)
		require.EqualValues(t, 1, x.Gaps)
		require.EqualValues(t, 1, x.Rejected)
		require.EqualValues(t, 9, x.Events[0].Height)
		require.Empty(t, d.obs.Snapshot().Events)
	}
}
