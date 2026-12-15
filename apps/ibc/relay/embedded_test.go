package relay

import (
	"bytes"
	"encoding/json"
	"errors"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/native"
	"io"
	"net/http"
	"testing"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	cjson "github.com/cometbft/cometbft/libs/json"
	ct "github.com/cometbft/cometbft/rpc/core/types"
)

type recoveryTransport func(*http.Request) (*http.Response, error)

func (t recoveryTransport) RoundTrip(r *http.Request) (*http.Response, error) { return t(r) }
func TestEmbeddedPendingBeforeProof(t *testing.T) {
	a := ibc.End{Chain: ibc.Pledge2Chain, Channel: "channel-632"}
	b := ibc.End{Chain: "provider", Channel: "channel-614"}
	obs, err := ibc.New(a.Chain, []ibc.Route{{A: a, B: b}})
	if err != nil {
		t.Fatal(err)
	}
	for _, hint := range []ibc.Event{{Kind: ibc.Send, Sequence: "3", Src: a, Dst: b}, {Kind: ibc.WriteAck, Sequence: "3", Src: b, Dst: a}} {
		for _, tc := range []struct {
			height int64
			value  string
			wait   bool
		}{{41, "", true}, {41, "existing", false}, {42, "", false}} {
			profile, _ := native.ForChain(a.Chain)
			n := Embedded{profile: profile, obs: obs, status: onlyStatus{Height: 42, ProofHeight: 41}}
			n.http = &http.Client{Transport: recoveryTransport(func(r *http.Request) (*http.Response, error) {
				var q request
				if json.NewDecoder(r.Body).Decode(&q) != nil || q.Height != 41 || !bytes.Contains(q.Data, []byte("channel-632/sequences/3")) {
					t.Fatal(q)
				}
				var v ct.ResultABCIQuery
				v.Response.Height = tc.height
				v.Response.Key = q.Data
				v.Response.Value = []byte(tc.value)
				data, e := cjson.Marshal(v)
				if e != nil {
					t.Fatal(e)
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(data))}, nil
			})}
			_, err := n.FindCommitted(t.Context(), hint)
			if err == nil || errors.Is(err, ErrWait) != tc.wait {
				t.Fatal(tc, err)
			}
		}
	}
}
