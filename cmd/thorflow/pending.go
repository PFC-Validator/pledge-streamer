package main

import (
	"encoding/hex"
	"encoding/json"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"time"
)

func units(n string, d int) string {
	if len(n) == 0 || len(n) > 80 || strings.Trim(n, "0123456789") != "" {
		return "unknown"
	}
	if len(n) <= d {
		n = strings.Repeat("0", d+1-len(n)) + n
	}
	i := len(n) - d
	return strings.TrimRight(strings.TrimRight(n[:i]+"."+n[i:], "0"), ".")
}
func call(id int, method string, params ...any) map[string]any {
	if params == nil {
		params = []any{}
	}
	return map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params}
}
func rpc(url, method string, out any, params ...any) bool {
	var r struct{ Result json.RawMessage }
	return request(url, call(1, method, params...), &r) == nil && string(r.Result) != "null" && json.Unmarshal(r.Result, out) == nil
}

var assetName = regexp.MustCompile("^[A-Z0-9.~-]{1,100}$")

// THORNode 3.22.2 common.Asset.ShortCode, case folded for memo parsing.
var shortCodes = map[string]string{
	"R": "THOR.RUNE", "B": "BTC.BTC", "E": "ETH.ETH", "G": "GAIA.ATOM", "D": "DOGE.DOGE", "L": "LTC.LTC",
	"C": "BCH.BCH", "A": "AVAX.AVAX", "S": "BSC.BNB", "F": "BASE.ETH", "TR": "TRON.TRX", "X": "XRP.XRP",
	"O": "SOL.SOL", "TA": "TAO.TAO", "Z": "ZEC.ZEC", "M": "XMR.XMR", "P": "POL.POL", "U": "SUI.SUI",
	"DO": "DOT.DOT", "AD": "ADA.ADA",
}

func target(memo string) string {
	p := strings.SplitN(strings.ToUpper(memo), ":", 3)
	if len(p) < 2 || (p[0] != "=" && p[0] != "SWAP" && p[0] != "=<" && p[0] != "S") || !assetName.MatchString(p[1]) {
		return ""
	}
	if full, ok := shortCodes[p[1]]; ok {
		return full
	}
	return p[1]
}

type tx struct{ To, Input, Value, Hash string }

func deposit(v vault, x tx, now int64) (order, bool) {
	var o order
	id := strings.TrimPrefix(x.Hash, "0x")
	if !validID.MatchString(id) || len(v.Router) != 42 || !strings.EqualFold(v.Router, x.To) || !strings.HasPrefix(x.Input, "0x44bc937b") || len(x.Input) > 2048 {
		return o, false
	}
	b, err := hex.DecodeString(x.Input[10:])
	if err != nil || len(b) < 192 || !strings.EqualFold("0x"+hex.EncodeToString(b[12:32]), v.Address) {
		return o, false
	}
	word := func(i int) *big.Int { return new(big.Int).SetBytes(b[i*32 : (i+1)*32]) }
	if word(3).Cmp(big.NewInt(160)) != 0 || word(4).Cmp(big.NewInt(now)) <= 0 || word(5).Cmp(big.NewInt(int64(len(b)-192))) > 0 {
		return o, false
	}
	dest := target(string(b[192 : 192+word(5).Int64()]))
	if dest == "" {
		return o, false
	}
	o = order{Chain: "ETH", ID: strings.ToUpper(id), Stage: "Pending", Target: dest}
	if word(1).Sign() == 0 {
		n, ok := new(big.Int).SetString(strings.TrimPrefix(x.Value, "0x"), 16)
		if !ok || n.Sign() <= 0 {
			return order{}, false
		}
		o.Input = "ETH.ETH"
		o.Amount = units(n.String(), 18)
	} else {
		if word(2).Sign() == 0 {
			return order{}, false
		}
		o.Input = "ERC20-0x" + hex.EncodeToString(b[44:64])
		o.Amount = word(2).String() + " raw"
	}
	return o, true
}
func ethereum(v vault) ([]order, string) {
	var chain string
	var block struct {
		Timestamp    string
		Transactions []tx
	}
	if !rpc(*eth, "eth_chainId", &chain) || chain != "0x1" {
		return nil, "identity unverified"
	}
	var syncing json.RawMessage
	if !rpc(*eth, "eth_syncing", &syncing) {
		return nil, "unavailable"
	}
	if string(syncing) != "false" {
		return nil, "syncing"
	}
	if !rpc(*eth, "eth_getBlockByNumber", &block, "pending", true) || block.Transactions == nil || len(v.Router) != 42 {
		return nil, "unavailable"
	}
	stamp, _ := strconv.ParseInt(strings.TrimPrefix(block.Timestamp, "0x"), 16, 64)
	now := time.Now().Unix()
	if now-stamp > 60 || stamp > now+30 {
		return nil, "stale"
	}
	var rows []order
	for _, x := range block.Transactions {
		if o, ok := deposit(v, x, now); ok {
			o.Seen = time.Now().UTC()
			rows = append(rows, o)
		}
	}
	return rows, "sampled"
}

type bitcoinTx struct {
	Txid string
	Vout []struct {
		Value        json.Number
		ScriptPubKey struct{ Address, Asm string }
	}
}

func payment(v vault, x bitcoinTx) (order, bool) {
	if !validID.MatchString(x.Txid) || v.Address == "" || len(x.Vout) == 0 || len(x.Vout) > 10 || x.Vout[0].ScriptPubKey.Address != v.Address {
		return order{}, false
	}
	for _, out := range x.Vout {
		data, ok := strings.CutPrefix(out.ScriptPubKey.Asm, "OP_RETURN ")
		if !ok {
			continue
		}
		b, err := hex.DecodeString(data)
		if err != nil || target(string(b)) == "" {
			continue
		}
		value, ok := new(big.Rat).SetString(x.Vout[0].Value.String())
		if !ok || value.Sign() <= 0 {
			return order{}, false
		}
		return order{ID: strings.ToUpper(x.Txid), Chain: "BTC", Stage: "Pending", Amount: value.FloatString(8), Input: "BTC.BTC", Target: target(string(b))}, true
	}
	return order{}, false
}
func (t *tracker) bitcoinPool(v vault) ([]order, string) {
	if t.btcVault != v.Address {
		t.bitcoin = nil
		t.lastBTC = time.Time{}
		t.pool = nil
		t.btcVault = v.Address
	}
	if time.Since(t.lastBTC) < 15*time.Second {
		return t.bitcoin, t.btcState
	}
	var info struct {
		Chain string
		Sync  bool `json:"initialblockdownload"`
		Time  int64
	}
	if !rpc(*btc, "getblockchaininfo", &info) || info.Chain != "main" {
		return nil, "identity unverified"
	}
	if info.Sync {
		return nil, "syncing"
	}
	if age := time.Now().Unix() - info.Time; age > 7200 || age < -7200 {
		return nil, "stale"
	}
	var ids []string
	if !rpc(*btc, "getrawmempool", &ids) || ids == nil {
		return nil, "unavailable"
	}
	next := map[string]bool{}
	var batch []any
	for _, id := range ids {
		if !validID.MatchString(id) {
			continue
		}
		next[id] = true
		if t.pool != nil && !t.pool[id] && len(batch) < 128 {
			batch = append(batch, call(len(batch)+1, "getrawtransaction", id, true))
		}
	}
	var rows []order
	for _, o := range t.bitcoin {
		if next[strings.ToLower(o.ID)] {
			rows = append(rows, o)
		}
	}
	if len(batch) > 0 {
		var result []struct{ Result bitcoinTx }
		if request(*btc, batch, &result) != nil || len(result) != len(batch) {
			return nil, "unavailable"
		}
		before := t.scanned
		for _, r := range result {
			if validID.MatchString(r.Result.Txid) {
				t.scanned++
			}
			if o, ok := payment(v, r.Result); ok && next[r.Result.Txid] {
				o.Seen = time.Now().UTC()
				rows = append(rows, o)
			}
		}
		if before == t.scanned {
			return nil, "batch unavailable"
		}
	}
	t.pool = next
	t.lastBTC = time.Now()
	t.bitcoin = rows
	t.btcState = "sampled"
	return rows, t.btcState
}
func (t *tracker) track(s *snapshot, candidates []order) {
	if t.watch == nil {
		t.watch = map[string]order{}
	}
	// Affiliate conversions can reuse the inbound ID on a different chain.
	type origin struct{ chain, id string }
	known := map[origin]bool{}
	for i, o := range s.Orders {
		known[origin{o.Chain, o.ID}] = true
		if old, ok := t.watch[o.ID]; ok && old.Chain == o.Chain {
			s.Orders[i].Seen = old.Seen
		}
	}
	for _, o := range candidates {
		if known[origin{o.Chain, o.ID}] {
			continue
		}
		if o.Seen.IsZero() {
			o.Seen = s.Time
		}
		if old, ok := t.watch[o.ID]; ok && old.Chain == o.Chain {
			o.Seen = old.Seen
		}
		if len(t.watch) < 128 || !t.watch[o.ID].Seen.IsZero() {
			t.watch[o.ID] = o
		} else {
			s.Sources["Stages"] = "partial"
		}
		known[origin{o.Chain, o.ID}] = true
		s.Orders = append(s.Orders, o)
	}
	budget := 4
	for id, o := range t.watch {
		if s.Time.Sub(o.Seen) > time.Hour {
			delete(t.watch, id)
			continue
		}
		if known[origin{o.Chain, id}] {
			continue
		}
		o.Stage = "Unconfirmed"
		if budget > 0 {
			budget--
			var status struct {
				Observed struct{ Completed bool } `json:"inbound_observed"`
				Final    struct{ Completed bool } `json:"inbound_finalised"`
				Done     struct{ Completed bool } `json:"swap_finalised"`
			}
			if readAt(*lcd+"/thorchain/tx/stages/"+id, nil, &status, s.Height) == nil {
				if status.Done.Completed {
					delete(t.watch, id)
					continue
				}
				if status.Final.Completed {
					o.Stage = "Finalised"
				} else if status.Observed.Completed {
					o.Stage = "Observed"
				}
			} else {
				s.Sources["Stages"] = "partial"
			}
		} else {
			s.Sources["Stages"] = "partial"
		}
		s.Orders = append(s.Orders, o)
	}
}
