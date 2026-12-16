package comet38

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/PFC-Validator/pledge-streamer/appviews"
	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/cometbft/cometbft/proxy"
	"google.golang.org/protobuf/encoding/protowire"
)

type viewApp struct {
	proxy.AppConnQuery
	query func(*abci.RequestQuery) *abci.ResponseQuery
}

func (a viewApp) Query(_ context.Context, q *abci.RequestQuery) (*abci.ResponseQuery, error) {
	return a.query(q), nil
}

func TestPinnedViews(t *testing.T) {
	t.Setenv("PLEDGE_STATE_VIEWS", "")
	stop, err := StartViews(t.Context(), nil, "", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	stop()
	h := appviews.Head{Height: 7}
	p, err := appviews.Load("../../examples/state-views/phoenix.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range p.Queries {
		height := h.Height
		read := localView(viewApp{query: func(r *abci.RequestQuery) *abci.ResponseQuery {
			if r.Height != 7 {
				t.Fatal(r)
			}
			key, ok := fieldsOne(r.Data, 1)
			if !ok || len(key) != 1 {
				t.Fatal(r)
			}
			var raw []byte
			switch r.Path {
			case "/cosmos.bank.v1beta1.Query/DenomMetadata":
				if string(key[0]) != q.Denom {
					t.Fatal(r)
				}
				raw = protowire.AppendString([]byte{26}, q.Denom)
			case "/cosmwasm.wasm.v1.Query/SmartContractState":
				first := protowire.AppendString([]byte{10}, q.Contract)
				if len(r.Data) <= len(first) || r.Data[len(first)] != 18 || string(key[0]) != q.Contract {
					t.Fatal(r)
				}
				msg, n := protowire.ConsumeBytes(r.Data[len(first)+1:])
				if n < 0 || len(r.Data) != len(first)+1+n {
					t.Fatal(r)
				}
				switch {
				case q.Denom != "":
					if string(msg) != `{"native_token":{"denom":"`+q.Denom+`"}}` {
						t.Fatal(r)
					}
					raw = []byte("6")
				case len(q.Msg) > 0:
					if string(msg) != string(q.Msg) {
						t.Fatal(r)
					}
					raw = []byte(`{"assets":[]}`)
				default:
					if string(msg) != `{"token_info":{}}` {
						t.Fatal(r)
					}
					raw = []byte(`{"name":"LP","decimals":6}`)
				}
			default:
				t.Fatal(r)
			}
			return &abci.ResponseQuery{Height: height, Value: protowire.AppendBytes([]byte{10}, raw)}
		}})
		v, err := read(t.Context(), h, q)
		if err != nil || !json.Valid(v) {
			t.Fatal(string(v), err)
		}
		height--
		if _, err := read(t.Context(), h, q); err == nil {
			t.Fatal("accepted stale read")
		}
	}
}
func TestPinnedBankBalance(t *testing.T) {
	q := appviews.Request{Name: "reserve", Account: "fixture", Denom: "uatom"}
	if q.Token().Valid() {
		t.Fatal("balance treated as metadata")
	}
	app := viewApp{query: func(r *abci.RequestQuery) *abci.ResponseQuery {
		if r.Path != "/cosmos.bank.v1beta1.Query/Balance" || string(r.Data) != "\x0a\x07fixture\x12\x05uatom" {
			t.Fatal(r)
		}
		coin := protowire.AppendString([]byte{10}, "uatom")
		coin = protowire.AppendString(append(coin, 18), "9007199254740993")
		return &abci.ResponseQuery{Height: r.Height, Value: protowire.AppendBytes([]byte{10}, coin)}
	}}
	b, err := localView(app)(t.Context(), appviews.Head{Height: 7}, q)
	if err != nil || string(b) != `{"amount":"9007199254740993","denom":"uatom"}` {
		t.Fatal(string(b), err)
	}
}
