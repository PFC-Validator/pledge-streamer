// Command token-snapshot captures a bounded set of bank and CW20 metadata
// at one block. The collector runs separately from the GraphQL service.
package main

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/tokenmeta"
	"golang.org/x/time/rate"
)

type asset struct {
	tokenmeta.Key
	Symbol string `json:"symbol,omitempty"`
}
type plan struct {
	ChainID      string  `json:"chainId"`
	Slug         string  `json:"slug"`
	Incarnation  int     `json:"incarnation"`
	CoinRegistry string  `json:"coinRegistry,omitempty"`
	Tokens       []asset `json:"tokens"`
}

type node struct {
	base   string
	client *http.Client
	limit  *rate.Limiter
	height string
}

func (n node) get(ctx context.Context, path string, out any) error {
	if err := n.limit.Wait(ctx); err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, n.base+path, nil)
	if err != nil {
		return err
	}
	if n.height != "" {
		req.Header.Set("x-cosmos-block-height", n.height)
	}
	res, err := n.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("LCD HTTP %d", res.StatusCode)
	}
	if n.height != "" {
		seen := false
		for _, k := range []string{"grpc-metadata-x-cosmos-block-height", "x-cosmos-block-height"} {
			for _, v := range res.Header.Values(k) {
				if v != n.height {
					return errors.New("mixed LCD heights")
				}
				seen = true
			}
		}
		if !seen {
			return errors.New("unconfirmed LCD height")
		}
	}
	const max = 4 << 20
	raw, err := io.ReadAll(io.LimitReader(res.Body, max+1))
	if err != nil {
		return err
	}
	if len(raw) > max || strings.TrimSpace(string(raw)) == "null" {
		return errors.New("invalid LCD response")
	}
	return json.Unmarshal(raw, out)
}

func (n node) smart(ctx context.Context, address, msg string, out any) error {
	var res struct{ Data json.RawMessage }
	if err := n.get(ctx, "/cosmwasm/wasm/v1/contract/"+address+"/smart/"+url.PathEscape(base64.StdEncoding.EncodeToString([]byte(msg))), &res); err != nil {
		return err
	}
	if len(res.Data) == 0 || string(res.Data) == "null" {
		return errors.New("missing smart result")
	}
	return json.Unmarshal(res.Data, out)
}

func (n node) lookup(ctx context.Context, a asset, registry string) (tokenmeta.Entry, error) {
	e := tokenmeta.Entry{Key: a.Key}
	if a.CW20 != "" {
		var v struct {
			Symbol, Name string
			Decimals     *int32
		}
		if err := n.smart(ctx, a.CW20, `{"token_info":{}}`, &v); err != nil {
			return e, err
		}
		source := "cw20.token_info"
		if v.Symbol != "" {
			e.Symbol, e.SymbolSource = &v.Symbol, &source
		}
		if v.Name != "" {
			e.Name, e.NameSource = &v.Name, &source
		}
		if v.Decimals != nil {
			e.Decimals, e.DecimalsSource = v.Decimals, &source
		}
		return e, nil
	}
	var response struct {
		Metadata struct {
			Base, Display, Name, Symbol string
			Units                       []struct {
				Denom    string
				Exponent *int32
			} `json:"denom_units"`
		}
	}
	if err := n.get(ctx, "/cosmos/bank/v1beta1/denoms_metadata_by_query_string?denom="+url.QueryEscape(a.Denom), &response); err != nil {
		return e, err
	}
	b := response.Metadata
	if b.Base != a.Denom {
		return e, errors.New("mismatched bank denom")
	}
	source := "bank"
	if a.Symbol != "" {
		label := "operator"
		e.Symbol, e.SymbolSource = &a.Symbol, &label
	} else if b.Symbol != "" && !strings.Contains(b.Symbol, "/") && !strings.HasPrefix(strings.ToLower(b.Symbol), "0x") {
		e.Symbol, e.SymbolSource = &b.Symbol, &source
	}
	if b.Name != "" && !strings.Contains(b.Name, "/") {
		e.Name, e.NameSource = &b.Name, &source
	}
	// An IBC trace's base unit alone says nothing about display precision.
	for _, unit := range b.Units {
		if b.Display != "" && unit.Denom == b.Display && unit.Exponent != nil {
			if e.Decimals != nil {
				return e, errors.New("duplicate bank display unit")
			}
			e.Decimals, e.DecimalsSource = unit.Exponent, &source
		}
	}
	if e.Decimals == nil && registry != "" {
		msg, _ := json.Marshal(map[string]any{"native_token": map[string]string{"denom": a.Denom}})
		var d *int32
		if err := n.smart(ctx, registry, string(msg), &d); err != nil {
			return e, err
		}
		if d != nil {
			src := "astroport:" + registry
			e.Decimals, e.DecimalsSource = d, &src
		}
	}
	return e, nil
}

func capture(ctx context.Context, n node, p plan, h int) (tokenmeta.Snapshot, error) {
	var s tokenmeta.Snapshot
	if h < 0 || !tokenmeta.Text(p.Slug, 128) || !tokenmeta.Text(p.ChainID, 128) || p.Incarnation < 1 || len(p.Tokens) < 1 || len(p.Tokens) > tokenmeta.MaxTokens ||
		p.CoinRegistry != "" && !(tokenmeta.Key{CW20: p.CoinRegistry}).Valid() {
		return s, errors.New("invalid capture plan")
	}
	seen := map[tokenmeta.Key]bool{}
	for _, a := range p.Tokens {
		if !a.Key.Valid() || seen[a.Key] || a.Symbol != "" && (a.CW20 != "" || !tokenmeta.Text(a.Symbol, 64)) {
			return s, errors.New("invalid or duplicate asset")
		}
		seen[a.Key] = true
	}
	var b struct {
		ID    struct{ Hash []byte } `json:"block_id"`
		Block struct {
			Header struct {
				Height int32  `json:"height,string"`
				Chain  string `json:"chain_id"`
			}
		}
	}
	suffix := "latest"
	if h != 0 {
		suffix = strconv.Itoa(h)
	}
	if err := n.get(ctx, "/cosmos/base/tendermint/v1beta1/blocks/"+suffix, &b); err != nil {
		return s, err
	}
	head := b.Block.Header
	if head.Chain != p.ChainID || head.Height < 1 || h != 0 && int(head.Height) != h || len(b.ID.Hash) != 32 {
		return s, errors.New("mismatched or invalid block")
	}
	n.height = strconv.Itoa(int(head.Height))
	s = tokenmeta.Snapshot{ChainID: p.ChainID, Slug: p.Slug, Incarnation: p.Incarnation, Height: head.Height, Hash: strings.ToUpper(hex.EncodeToString(b.ID.Hash))}
	for i, a := range p.Tokens {
		e, err := n.lookup(ctx, a, p.CoinRegistry)
		if err != nil {
			return tokenmeta.Snapshot{}, fmt.Errorf("token %d: %w", i+1, err)
		}
		s.Tokens = append(s.Tokens, e)
	}
	return s, s.Validate()
}

func main() {
	lcd := flag.String("lcd", "", "trusted HTTPS LCD origin")
	input := flag.String("plan", "", "JSON plan file")
	height := flag.Int("height", 0, "committed height (default latest)")
	flag.Parse()
	u, err := url.Parse(*lcd)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" && u.Path != "/" || *input == "" || flag.NArg() != 0 {
		log.Fatal("expected -lcd https://host -plan path [-height H]")
	}
	f, err := os.Open(*input)
	if err != nil {
		log.Fatal(err)
	}
	var p plan
	if err = tokenmeta.Decode(f, &p); err != nil {
		log.Fatal(err)
	}
	f.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	client := &http.Client{Timeout: 12 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	s, err := capture(ctx, node{base: strings.TrimRight(u.String(), "/"), client: client, limit: rate.NewLimiter(3, 1)}, p, *height)
	if err != nil {
		log.Fatal(err)
	}
	raw, err := json.Marshal(s)
	if err != nil {
		log.Fatal(err)
	}
	if len(raw)+1 > tokenmeta.MaxBytes {
		log.Fatal("snapshot exceeds 4 MiB")
	}
	if _, err = os.Stdout.Write(append(raw, '\n')); err != nil {
		log.Fatal(err)
	}
}
