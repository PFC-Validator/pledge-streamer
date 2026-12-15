package checkpoint

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"golang.org/x/time/rate"
)

const xAstro = "native:ibc/65B3EB6263482979FD7A80E3FFB9D0C85CFBF6DB63EB8DDE918B2984A40CEAB6"
const xTrace = `{"path":"transfer/channel-229","base_denom":"factory/neutron1zlf3hutsa4qnmue53lz2tfxrutp8y2e3rj4nkghg3rupgl4mqy8s5jgxsn/xASTRO"}`

func TestPinnedSingleAssets(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-cosmos-block-height") != "42" {
			t.Error("unpinned source")
		}
		w.Header().Set("grpc-metadata-x-cosmos-block-height", "42")
		path := r.URL.Path
		denom := r.URL.Query().Get("denom")
		switch path {
		case "/cosmos/bank/v1beta1/balances/terra1single/by_denom":
			fmt.Fprintf(w, `{"balance":{"denom":%q,"amount":"4"}}`, denom)
		case "/cosmos/bank/v1beta1/supply/by_denom":
			fmt.Fprintf(w, `{"amount":{"denom":%q,"amount":"23"}}`, denom)
		case "/ibc/apps/transfer/v1/denom_traces/" + strings.TrimPrefix(xAstro, "native:ibc/"):
			fmt.Fprintf(w, `{"denom_trace":%s}`, xTrace)
		default:
			contract, raw, _ := strings.Cut(strings.TrimPrefix(path, "/cosmwasm/wasm/v1/contract/"), "/smart/")
			msg, _ := base64.StdEncoding.DecodeString(raw)
			switch contract {
			case strings.TrimPrefix(vcaUSDC, "cw20:"), strings.TrimPrefix(vcaWBTC, "cw20:"):
				switch string(msg) {
				case `{"token_info":{}}`:
					fmt.Fprint(w, `{"data":{"total_supply":"23"}}`)
					return
				case `{"balance":{"address":"terra1single"}}`:
					fmt.Fprint(w, `{"data":{"balance":"4"}}`)
					return
				}
			case creda:
				for _, id := range []string{vcaUSDC, vcaWBTC} {
					if string(msg) == fmt.Sprintf(`{"asset_state":{"info":{"native":%q}}}`, credaDenom(id)) {
						fmt.Fprintf(w, `{"data":{"info":{"native":%q},"vproxy_addr":%q,"supply_index":"1.001","supply_vtotal":"22"}}`, credaDenom(id), strings.TrimPrefix(id, "cw20:"))
						return
					}
				}
			case capaHub:
				if string(msg) == `{"state":{}}` {
					fmt.Fprint(w, `{"data":{"total_ustake":"23","total_utoken":"28","exchange_rate":"1.217"}}`)
					return
				}
			case "terra1lp":
				if string(msg) == `{"minter":{}}` {
					fmt.Fprint(w, `{"data":{"minter":"terra1pair"}}`)
					return
				}
			case "terra1pair":
				if string(msg) == `{"pool":{}}` {
					fmt.Fprint(w, `{"data":{"total_share":"25"}}`)
					return
				}
			case "terra1broken":
				http.Error(w, "pair unavailable", 500)
				return
			}
			t.Errorf("unexpected contract query %s %s", contract, msg)
			http.Error(w, "unexpected", 500)
		}
	}))
	defer srv.Close()
	c := client{ctx: t.Context(), base: srv.URL, http: srv.Client(), height: 42, limit: rate.NewLimiter(rate.Inf, 1)}
	s := fixture(42)
	g := s.Groups["single"]
	for _, id := range []string{vcaUSDC, vcaWBTC, ampCAPA, xAstro} {
		p := &Pool{Total: "4", Shares: "4", Stake: map[string]string{"owner": "4"}}
		if err := c.observeAsset(g, id, p); err != nil {
			t.Fatalf("%s: %v", id, err)
		}
		if p.SingleAsset == nil || p.SingleAsset.Custody != "4" || p.SingleAsset.Supply != "23" || p.Pair != "" || p.Reserves != nil {
			t.Fatalf("wrong asset %s: %+v", id, p)
		}
		g.Pools[id] = p
	}
	path, err := s.Save(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	restored, err := Read(path)
	if err != nil {
		t.Fatal(err)
	}
	if restored.Groups["single"].Pools[xAstro].SingleAsset.Kind != "ibc_voucher" {
		t.Fatal("lost trace")
	}
	g.Pools[xAstro].SingleAsset.State = json.RawMessage(strings.Replace(xTrace, "229", "222", 1))
	if s.Validate() == nil {
		t.Fatal("accepted wrong IBC trace")
	}
	g.Pools[xAstro].SingleAsset.State = json.RawMessage(xTrace)
	g.Pools[ampCAPA].SingleAsset.Supply = "24"
	if s.Validate() == nil {
		t.Fatal("accepted wrong hub supply")
	}
	g.Pools[ampCAPA].SingleAsset.Supply = "23"
	g.Pools[vcaUSDC].SingleAsset.State = g.Pools[vcaWBTC].SingleAsset.State
	if s.Validate() == nil {
		t.Fatal("accepted a different Creda market")
	}
	var lp Pool
	if err := c.observeAsset(g, "cw20:terra1lp", &lp); err != nil || lp.Pair != "terra1pair" || lp.SingleAsset != nil || string(lp.Reserves) != `{"total_share":"25"}` {
		t.Fatal("LP in single lane", lp, err)
	}
	if err := c.observeAsset(g, "cw20:terra1broken", &Pool{}); err == nil {
		t.Fatal("hidden LP failure")
	}
}
