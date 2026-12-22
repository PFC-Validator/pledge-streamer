package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestPinnedPoolContract(t *testing.T) {
	var wrong, halt bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.Header.Get("X-Cosmos-Block-Height") != "29213600" {
			t.Error("missing pin")
		}
		w.Header().Set("Grpc-Metadata-X-Cosmos-Block-Height", "29213600")
		switch r.URL.Path {
		case "/thorchain/network":
			fmt.Fprint(w, `{"native_tx_fee_rune":"2000000"}`)
		case "/thorchain/mimir":
			h := 0
			if halt {
				h = 1
			}
			fmt.Fprintf(w, `{"TRADEACCOUNTSENABLED":1,"TRADEACCOUNTSSLIPMINBPS":10,"STABLESLIPMINBPS":10,"L1SLIPMINBPS":10,"HALTTRADING":%d}`, h)
		case "/thorchain/pools":
			if wrong {
				w.Header().Set("Grpc-Metadata-X-Cosmos-Block-Height", "29213601")
			}
			fmt.Fprint(w, `[{"asset":"BTC.BTC","balance_asset":"10","balance_rune":"15000","status":"Available"}]`)
		case "/thorchain/quote/swap":
			fmt.Fprint(w, `{"expected_amount_out":"110123456"}`)
		default:
			t.Error("unexpected request")
		}
	}))
	defer server.Close()
	old := *lcd
	*lcd = server.URL
	defer func() { *lcd = old }()
	s := snapshot{Height: 29213600}
	if readPools(&s) != "live" || s.State.Reference != 110123456 || s.State.FeeRune != 2000000 || len(s.State.Pools) != 1 {
		t.Fatal(s)
	}
	s.State = nil
	wrong = true
	if readPools(&s) != "unavailable" || s.State != nil {
		t.Fatal("mixed heights")
	}
	wrong = false
	halt = true
	if readPools(&s) != "halted" || s.State != nil {
		t.Fatal("halted")
	}
}
