package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay"
	core "github.com/cometbft/cometbft/rpc/core/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	"github.com/cosmos/cosmos-sdk/types/bech32"
	client "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	channel "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	"github.com/stretchr/testify/require"
)

func postRecovery(h http.Handler, q any) *httptest.ResponseRecorder {
	b, _ := json.Marshal(q)
	r := httptest.NewRequest("POST", "/api/recovery", bytes.NewReader(b))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

type tappedReader struct {
	relay.Source
	calls int
}

func (s *tappedReader) Commit(context.Context, *int64) (*core.ResultCommit, error) {
	s.calls++
	return nil, errors.New("do not leak upstream details")
}
func TestRecoveryEndpoint(t *testing.T) {
	for _, rpc := range []string{"http://example.org:443", "http://127.0.0.1:80/path", "https://example.org:443", "http://username@127.0.0.1:8080"} {
		_, e := newRecovery(map[string]RecoveryNode{"A": {RPC: rpc, Prefix: "terra"}}, nil)
		require.Error(t, e)
	}
	path := []ibc.Route{{A: ibc.End{Chain: "phoenix-1", Channel: "channel-3"}, B: ibc.End{Chain: "secret-4", Channel: "channel-16"}}}
	h, e := newRecovery(nil, path)
	require.NoError(t, e)
	req := recoveryRequest{"recv", "phoenix-1", "secret-4", "channel-3", "channel-16", "1", "2", ""}
	require.Equal(t, 503, postRecovery(h, req).Code)
	cfg := map[string]RecoveryNode{"phoenix-1": {RPC: "http://127.0.0.1:8871", Prefix: "terra"}, "secret-4": {RPC: "http://127.0.0.1:8872", Prefix: "secret"}}
	h, e = newRecovery(cfg, path)
	require.NoError(t, e)
	a, b := &tappedReader{}, &tappedReader{}
	h.(*recovery).sources = map[string]relay.Source{"phoenix-1": a, "secret-4": b}
	require.Equal(t, 400, postRecovery(h, req).Code)
	require.Equal(t, 400, postRecovery(h, map[string]string{"rpc": "http://invalid.example"}).Code)
	for _, action := range []string{"recv", "ack", "timeout"} {
		req.Action = action
		prefix := "terra"
		if action == "recv" {
			prefix = "secret"
		}
		req.Signer, e = bech32.ConvertAndEncode(prefix, bytes.Repeat([]byte{3}, 20))
		require.NoError(t, e)
		for _, change := range []func(*recoveryRequest){
			func(q *recoveryRequest) { q.Height = "0" },
			func(q *recoveryRequest) { q.Sequence = "01" },
			func(q *recoveryRequest) { q.Sequence = "-1" },
			func(q *recoveryRequest) { q.Action = "send" },
			func(q *recoveryRequest) { q.DstChannel = "channel-4" },
			func(q *recoveryRequest) { q.Signer = "invalid" },
		} {
			q := req
			change(&q)
			require.Equal(t, 400, postRecovery(h, q).Code)
		}
		resp := postRecovery(h, req)
		require.Equal(t, 422, resp.Code)
		require.NotContains(t, resp.Body.String(), "upstream")
	}
	require.Equal(t, 2, a.calls)
	require.Equal(t, 1, b.calls)
}

func TestRecoveryWire(t *testing.T) {
	q := recoveryRequest{Action: "ack", Signer: "test-wallet"}
	update := &client.MsgUpdateClient{ClientId: "07-tendermint-9", Signer: q.Signer}
	ack := &channel.MsgAcknowledgement{Signer: q.Signer}
	out, e := recoveryWire(q, "phoenix-1", []sdk.Msg{update, ack})
	require.NoError(t, e)
	require.Equal(t, 1, out.Updates)
	require.Equal(t, update.ClientId, out.ClientID)
	b, e := json.Marshal(out)
	require.NoError(t, e)
	require.True(t, strings.Contains(string(b), `"typeUrl":"/ibc.core.channel.v1.MsgAcknowledgement"`))
	require.Contains(t, string(b), `"action":"ack"`)
	_, e = recoveryWire(q, "phoenix-1", []sdk.Msg{ack, update})
	require.Error(t, e)
	_, e = recoveryWire(q, "phoenix-1", []sdk.Msg{&channel.MsgTimeout{}})
	require.Error(t, e)
}
