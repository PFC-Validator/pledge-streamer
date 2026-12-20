package gqlapi

import (
	"encoding/hex"
	"encoding/json"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"strings"
	"testing"
)

func TestVeronaEvents(t *testing.T) {
	raw := `{"events":[{"type":"tx","attributes":[{"key":"fee","value":"500uxion"},{"key":"signature","value":"omit"}]},{"type":"wasm-create_abstract_account","attributes":[{"key":"authenticator","value":"{\"EthWallet\":{\"signature\":\"omit\"}}"}]},{"type":"send_packet","attributes":[{"key":"packet_data_hex","value":"` + hex.EncodeToString([]byte(`{"amount":"123","denom":"uxion","memo":"omit"}`)) + `"}]}]}`
	s, err := (Transaction{Result: &raw}).VeronaEvents(t.Context())
	if err != nil || s == nil {
		t.Fatal(err)
	}
	if strings.Contains(*s, "omit") || !strings.Contains(*s, "EthWallet") || !strings.Contains(*s, "500uxion") || !strings.Contains(*s, "123") {
		t.Fatal(*s)
	}
}

func TestVeronaHistoryProjection(t *testing.T) {
	db, id, lane := fixtureLane(t, "verona", "xion-mainnet-1")
	raw := json.RawMessage(`{"txs_results":[{"events":[{"type":"send_packet","attributes":[{"key":"packet_data","value":"{\"denom\":\"uxion\",\"amount\":\"123\"}"},{"key":"packet_sequence","value":"31786"}]},{"type":"tx","attributes":[{"key":"signature","value":"omit"}]}]}]}`)
	block := store.Block{Height: 1, Hash: lane.AnchorHash, Time: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), Header: json.RawMessage(`{"chain_id":"xion-mainnet-1"}`), Results: raw, Transactions: []store.Transaction{{Raw: []byte("a")}}}
	if err := db.WriteBlocks(t.Context(), id, []store.Block{block}); err != nil {
		t.Fatal(err)
	}
	schema, err := Historical(db.Pool(), id)
	if err != nil {
		t.Fatal(err)
	}
	res := schema.Exec(t.Context(), `{transactionHistory(limit:100){items{veronaEvents}}}`, "", nil)
	s := string(res.Data)
	if len(res.Errors) != 0 || !strings.Contains(s, "31786") || !strings.Contains(s, "uxion") || strings.Contains(s, "omit") {
		t.Fatalf("%s %v", s, res.Errors)
	}
}
