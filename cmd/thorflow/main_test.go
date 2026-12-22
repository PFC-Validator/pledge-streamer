package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestDirectDeposits(t *testing.T) {
	v := vault{Address: "0x" + strings.Repeat("1", 40), Router: "0x" + strings.Repeat("2", 40)}
	memo := "=:b:bc1..."
	input := fmt.Sprintf("0x44bc937b%064s%064x%064x%064x%064x%064x%x", v.Address[2:], 0, 0, 160, 200, len(memo), memo)
	x := tx{To: v.Router, Input: input, Value: "0xde0b6b3a7640000", Hash: "0x" + strings.Repeat("a", 64)}
	if o, ok := deposit(v, x, 100); !ok || o.Target != "BTC.BTC" || o.Amount != "1" {
		t.Fatalf("%+v", o)
	}
	if _, ok := deposit(v, x, 201); ok {
		t.Fatal("expired")
	}
	for i := 0; i < len(input); i++ {
		y := x
		y.Input = input[:i]
		if _, ok := deposit(v, y, 100); ok {
			t.Fatal("truncated")
		}
	}
	x.Input = strings.Replace(input, strings.Repeat("1", 40), strings.Repeat("2", 40), 1)
	if _, ok := deposit(v, x, 100); ok {
		t.Fatal("wrong vault")
	}
}
func TestBitcoinAndLifecycle(t *testing.T) {
	var x bitcoinTx
	raw := fmt.Sprintf(`{"txid":"%s","vout":[{"value":0.00000019,"scriptPubKey":{"address":"vault"}},{"value":0,"scriptPubKey":{"asm":"OP_RETURN %s"}}]}`, strings.Repeat("b", 64), hex.EncodeToString([]byte("SWAP:e:0xabc")))
	if err := json.Unmarshal([]byte(raw), &x); err != nil {
		t.Fatal(err)
	}
	o, ok := payment(vault{Address: "vault"}, x)
	if !ok || o.Amount != "0.00000019" || o.Target != "ETH.ETH" {
		t.Fatal(o)
	}
	if _, ok := payment(vault{Address: "other"}, x); ok {
		t.Fatal("wrong destination")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Grpc-Metadata-X-Cosmos-Block-Height", "123")
		fmt.Fprint(w, `{"inbound_observed":{"completed":true}}`)
	}))
	defer srv.Close()
	old := *lcd
	*lcd = srv.URL
	defer func() { *lcd = old }()
	now := time.Now()
	tr := tracker{}
	s := snapshot{Time: now, Height: 123}
	tr.track(&s, []order{o, o})
	if len(s.Orders) != 1 {
		t.Fatal("duplicates")
	}
	s = snapshot{Time: now.Add(time.Minute), Height: 123, Sources: map[string]string{}}
	tr.track(&s, nil)
	if s.Orders[0].Stage != "Observed" || !s.Orders[0].Seen.Equal(now) {
		t.Fatal(s)
	}
	s.Orders = []order{{ID: o.ID, Chain: "TRON", Stage: "Filled"}}
	tr.track(&s, []order{o})
	if len(s.Orders) != 2 || !s.Orders[0].Seen.IsZero() || target("=:tr:dest") != "TRON.TRX" {
		t.Fatal(s)
	}
	s.Orders = []order{{ID: o.ID, Chain: "BTC", Stage: "Filled"}}
	tr.track(&s, []order{o})
	if len(s.Orders) != 1 || s.Orders[0].Stage != "Filled" || !s.Orders[0].Seen.Equal(now) {
		t.Fatal(s)
	}
}
func TestSlice(t *testing.T) {
	leg := func(in, out string) event {
		var e event
		raw := fmt.Sprintf(`{"type":"swap","attributes":[{"key":"coin","value":"%s"},{"key":"emit_asset","value":"%s"},{"key":"id","value":"%s-4"}]}`, in, out, strings.Repeat("F", 64))
		if err := json.Unmarshal([]byte(raw), &e); err != nil {
			t.Fatal(err)
		}
		return e
	}
	r := fills([]event{leg("150000000 BTC.BTC", "123 THOR.RUNE"), leg("123 THOR.RUNE", "123 ETH.ETH")}, 100)
	if len(r) != 1 || r[0].Amount != "1.5" || r[0].Target != "ETH.ETH" {
		t.Fatal(r)
	}
}
