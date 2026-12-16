package main

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/PFC-Validator/pledge-streamer/internal/tokenmeta"
	"golang.org/x/time/rate"
)

func TestPinnedCapture(t *testing.T) {
	f, err := os.Open("../../examples/token-metadata/phoenix.json")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var p plan
	if err = tokenmeta.Decode(f, &p); err != nil {
		t.Fatal(err)
	}
	p.Tokens = p.Tokens[:1]
	denom := p.Tokens[0].Denom
	for _, test := range []string{"ok", "wrong base", "stale", "no height", "wrong chain", "trace only", "zero precision", "duplicate", "invalid exponent"} {
		t.Run(test, func(t *testing.T) {
			plan := p
			if test == "trace only" {
				plan.CoinRegistry = ""
			}
			if test == "duplicate" {
				plan.Tokens = []asset{p.Tokens[0], p.Tokens[0]}
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if test == "duplicate" {
					t.Error("queried invalid plan")
				}
				if r.URL.Path == "/cosmos/base/tendermint/v1beta1/blocks/latest" {
					chain := "phoenix-1"
					if test == "wrong chain" {
						chain = "other"
					}
					fmt.Fprintf(w, `{"block_id":{"hash":%q},"block":{"header":{"chain_id":%q,"height":"123"}}}`, base64.StdEncoding.EncodeToString([]byte(strings.Repeat("x", 32))), chain)
					return
				}
				if r.Header.Get("x-cosmos-block-height") != "123" {
					t.Error("missing height pin")
				}
				if test != "no height" {
					w.Header().Set("grpc-metadata-x-cosmos-block-height", "123")
				}
				if test == "stale" {
					w.Header().Set("x-cosmos-block-height", "122")
				}
				if r.URL.Path == "/cosmos/bank/v1beta1/denoms_metadata_by_query_string" {
					if r.URL.Query().Get("denom") != denom {
						t.Error("wrong denom")
					}
					base := denom
					if test == "wrong base" {
						base = "other"
					}
					display := "transfer/channel-1/factory/example/fuel"
					if test == "zero precision" {
						display = "fuel"
					}
					fmt.Fprintf(w, `{"metadata":{"base":%q,"display":%q,"denom_units":[{"denom":"fuel","exponent":0}],"name":"transfer/abc IBC token"}}`, base, display)
					return
				}
				msg := `{"native_token":{"denom":"` + denom + `"}}`
				if test == "zero precision" || r.URL.Path != "/cosmwasm/wasm/v1/contract/"+p.CoinRegistry+"/smart/"+base64.StdEncoding.EncodeToString([]byte(msg)) {
					t.Error("unexpected query", r.URL)
				}
				if test == "invalid exponent" {
					fmt.Fprint(w, `{"data":-1}`)
					return
				}
				fmt.Fprint(w, `{"data":6}`)
			}))
			defer server.Close()
			s, err := capture(t.Context(), node{base: server.URL, client: server.Client(), limit: rate.NewLimiter(rate.Inf, 1)}, plan, 0)
			if test != "ok" && test != "trace only" && test != "zero precision" {
				if err == nil {
					t.Fatal("accepted", test)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			e := s.Tokens[0]
			if s.Height != 123 || e.Name != nil || *e.SymbolSource != "operator" {
				t.Fatal(e)
			}
			if test == "trace only" {
				if e.Decimals != nil {
					t.Fatal("assumed decimals")
				}
				return
			}
			want := int32(6)
			if test == "zero precision" {
				want = 0
			}
			if e.Decimals == nil || *e.Decimals != want {
				t.Fatal(e)
			}
		})
	}
}
