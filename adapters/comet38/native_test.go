package comet38

import (
	"bytes"
	"encoding/json"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/native"
	"github.com/cometbft/cometbft/rpc/core"
	"google.golang.org/protobuf/encoding/protowire"
	"net/http/httptest"
	"testing"
)

func TestEmbeddedHost(t *testing.T) {
	queries := new(relayQueries)
	pool := new(relayPool)
	handler := nativeHandler(&core.Environment{ProxyAppQuery: queries, Mempool: pool}, native.Profile{Prefix: native.Prefix}, nil)
	post := func(op string, q native.Request) int {
		raw, _ := json.Marshal(q)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("POST", native.Prefix+op, bytes.NewReader(raw)))
		return w.Code
	}
	q := native.Request{Path: "/store/ibc/key", Height: 11, Prove: true, Data: []byte("nextChannelSequence")}
	if post("state", q) != 200 || post("rpc", q) == 200 {
		t.Fatal("bad proof interface")
	}
	q.Path = "/store/bank/key"
	if post("state", q) == 200 || queries.calls.Load() != 1 {
		t.Fatal("unexpected query")
	}
	wrap := func(b []byte) []byte { return protowire.AppendBytes([]byte{10}, b) }
	tx := func(url string) []byte { return wrap(wrap(wrap([]byte(url)))) }
	if post("admit", native.Request{Data: tx("/cosmos.bank.v1beta1.MsgSend")}) == 200 || pool.calls.Load() != 0 {
		t.Fatal("bank tx admitted")
	}
	if !maintenanceTx(tx("/ibc.core.channel.v1.MsgRecvPacket")) || maintenanceTx(append(tx("/ibc.core.channel.v1.MsgRecvPacket"), tx("/other")...)) {
		t.Fatal("message allowlist")
	}
	if ServePledge2(t.Context(), nil, "pledge-1", "") == nil {
		t.Fatal("wrong fork")
	}
}
