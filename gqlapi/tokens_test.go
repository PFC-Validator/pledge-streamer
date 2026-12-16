package gqlapi

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"github.com/PFC-Validator/pledge-streamer/internal/tokenmeta"
	graphql "github.com/graph-gophers/graphql-go"
)

func TestTokenMetadataBounds(t *testing.T) {
	_, schema, err := New(nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, args := range []string{"", `(denom:"uluna",cw20:"abc")`, `(denom:"")`, `(cw20:"uluna")`, `(denom:"ibc/1234")`, `(denom:" uluna")`, `(denom:"` + strings.Repeat("x", 129) + `")`} {
		res := schema.Exec(t.Context(), "{tokenMetadata"+args+"{symbol}}", "", nil)
		if len(res.Errors) == 0 {
			t.Fatal("accepted", args)
		}
	}
	res := schema.Exec(t.Context(), `{tokenMetadata(denom:"uluna"){symbol}}`, "", nil)
	if len(res.Errors) != 0 || string(res.Data) != `{"tokenMetadata":null}` {
		t.Fatal(res.Errors, string(res.Data))
	}
}

func TestTokenMetadataPhoenix(t *testing.T) {
	f, err := os.Open("../examples/token-metadata/phoenix-24225473.json")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var s tokenmeta.Snapshot
	if err = tokenmeta.Decode(f, &s); err != nil {
		t.Fatal(err)
	}
	if err = s.Validate(); err != nil {
		t.Fatal(err)
	}
	r, schema, err := New(nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	r.tokens = tokenIndex(s)
	res := schema.Exec(t.Context(), fmt.Sprintf(`{
 fuel:tokenMetadata(denom:%q){symbol name decimals height symbolSource}
 btc:tokenMetadata(denom:%q){symbol decimals}
 lp:tokenMetadata(cw20:%q){name symbol decimals nameSource}
 other:tokenMetadata(denom:%q){symbol}
 }`, s.Tokens[0].Denom, s.Tokens[1].Denom, s.Tokens[2].CW20, s.Tokens[2].CW20), "", nil)
	const want = `{"fuel":{"symbol":"FUEL","name":null,"decimals":6,"height":24225473,"symbolSource":"operator"},"btc":{"symbol":"WBTC","decimals":8},"lp":{"name":"IBC/-IBC/-LP","symbol":"uLP","decimals":6,"nameSource":"cw20.token_info"},"other":null}`
	if len(res.Errors) != 0 || string(res.Data) != want {
		t.Fatal(res.Errors, string(res.Data))
	}
}

func TestTokenMetadataPostgres(t *testing.T) {
	ctx := t.Context()
	db, id, lane := fixtureDB(t)
	if err := db.WriteBlocks(ctx, id, []store.Block{{Height: 1, Hash: lane.AnchorHash, Header: json.RawMessage(`{"chain_id":"fixture"}`), Time: time.Now().UTC(), Results: json.RawMessage(`{"txs_results":null}`)}}); err != nil {
		t.Fatal(err)
	}
	src, sym := "bank", "ABC"
	s := tokenmeta.Snapshot{Slug: lane.Slug, ChainID: lane.ChainID, Incarnation: lane.Incarnation, Height: 1, Hash: strings.ToUpper(lane.AnchorHash), Tokens: []tokenmeta.Entry{
		{Key: tokenmeta.Key{Denom: "uabc"}, Symbol: &sym, SymbolSource: &src},
		{Key: tokenmeta.Key{Denom: "uother"}, Decimals: new(int32), DecimalsSource: &src},
	}}
	opt := Options{TokenSnapshot: filepath.Join(t.TempDir(), "snapshot.json")}
	write := func(v tokenmeta.Snapshot) {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(opt.TokenSnapshot, b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(s)
	hist, err := HistoricalWithOptions(ctx, db.Pool(), id, opt)
	if err != nil {
		t.Fatal(err)
	}
	_, live, err := NewWithOptions(ctx, db.Pool(), id, opt)
	if err != nil {
		t.Fatal(err)
	}
	for _, schema := range []*graphql.Schema{hist, live} {
		res := schema.Exec(ctx, `{a:tokenMetadata(denom:"uabc"){symbol decimals} b:tokenMetadata(denom:"uother"){decimals} c:tokenMetadata(denom:"uABC"){symbol}}`, "", nil)
		if len(res.Errors) != 0 || string(res.Data) != `{"a":{"symbol":"ABC","decimals":null},"b":{"decimals":0},"c":null}` {
			t.Fatal(res.Errors, string(res.Data))
		}
	}
	for _, change := range []func(*tokenmeta.Snapshot){
		func(s *tokenmeta.Snapshot) { s.Hash = strings.Repeat("F", 64) }, func(s *tokenmeta.Snapshot) { s.Height++ }, func(s *tokenmeta.Snapshot) { s.Slug = "fork" }, func(s *tokenmeta.Snapshot) { s.ChainID = "other" }, func(s *tokenmeta.Snapshot) { s.Incarnation++ },
	} {
		bad := s
		change(&bad)
		write(bad)
		if _, err := HistoricalWithOptions(ctx, db.Pool(), id, opt); err == nil {
			t.Fatal("accepted mismatched snapshot", bad)
		}
	}
}
