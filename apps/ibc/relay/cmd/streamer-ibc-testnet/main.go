// Command streamer-ibc-testnet rehearses a single pinned ICS-20 pair at a time.
// Production chain IDs and arbitrary message input are deliberately unsupported.
package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/light"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	cmlight "github.com/cometbft/cometbft/light"
	rpc "github.com/cometbft/cometbft/rpc/client/http"
	core "github.com/cometbft/cometbft/rpc/core/types"
	ct "github.com/cometbft/cometbft/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	cl "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	mt "github.com/cosmos/ibc-go/v8/modules/core/23-commitment/types"
	tm "github.com/cosmos/ibc-go/v8/modules/light-clients/07-tendermint"
)

type wallet struct{ Address, PublicKey string }
type profile struct {
	Chain, RPC, Denom, Price, Pin string
	Height                        int64
	Unbond, Trust                 time.Duration
}

const day = 24 * time.Hour

var testnets = map[string]profile{
	"pledge-2":    {ibc.Pledge2Chain, "https://rpc.pledge-v2.pfc.zone:443", "uluna", "0.020", ibc.Pledge2Hash, ibc.Pledge2Height, 21 * day, 14 * day},
	"provider":    {"provider", "https://rpc.provider-sentry-01.hub-testnet.polypore.xyz:443", "uatom", "0.01", "AA95386305EE0CE37F09608982CACDB454231B8A058E843078875EB4547A89DE", 20260101, 21 * day, 14 * day},
	"osmo-test-5": {"osmo-test-5", "https://rpc.testnet.osmosis.zone:443", "uosmo", "0.032", "D9665E9229F7833A7270A19366AEBFAA54CDA20EEF5BBFFA4EC54D3A370E7EF6", 83778783, 5 * day, 3 * day},
}

type side struct {
	profile
	wallet
	node                  *rpc.HTTP
	client, conn, channel string
	anchor                *ct.SignedHeader
	vals                  *ct.ValidatorSet
}
type run struct {
	ctx         context.Context
	dir, signer string
	send        bool
}
type receipt struct {
	Chain, Address string
	Tx             tx.Result
	Height         int64
	Events         map[string]map[string]string
}
type stop struct{ e error }

func check(e error) {
	if e != nil {
		panic(stop{e})
	}
}

func require(ok bool, f string, a ...any) {
	if !ok {
		check(fmt.Errorf(f, a...))
	}
}

func height(chain string, h int64) cl.Height { return cl.NewHeight(cl.ParseChainID(chain), uint64(h)) }

func (r run) connect(key string, wallets map[string]wallet) *side {
	p := testnets[key]
	w := wallets[p.Chain]
	require(w.Address != "" && w.PublicKey != "", "missing %s public account", key)
	httpc := &http.Client{Timeout: 14 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	n, e := rpc.NewWithClient(p.RPC, "/websocket", httpc)
	check(e)
	b, e := n.Commit(r.ctx, &p.Height)
	check(e)
	check(b.SignedHeader.ValidateBasic(p.Chain))
	require(b.Height == p.Height && b.Header.Hash().String() == p.Pin && time.Since(b.Time) < p.Trust, "untrusted or stale %s checkpoint", p.Chain)
	vs, e := light.Validators(r.ctx, n, p.Height, b.ValidatorsHash)
	check(e)
	check(vs.VerifyCommitLight(p.Chain, b.Commit.BlockID, p.Height, b.Commit))
	return &side{profile: p, wallet: w, node: n, anchor: &b.SignedHeader, vals: vs}
}

func (r run) head(n *side, after int64) *ct.SignedHeader {
	for {
		b, e := n.node.Commit(r.ctx, nil)
		check(e)
		check(b.SignedHeader.ValidateBasic(n.Chain))
		require(time.Since(b.Time) < time.Minute && time.Until(b.Time) < 10*time.Second && b.Height > n.Height, "stale %s", n.Chain)
		if b.Height > after {
			return &b.SignedHeader
		}
		time.Sleep(time.Second)
	}
}

func (r run) create(dst, src *side) []sdk.Msg {
	b := r.head(src, 0)
	v, e := light.Validators(r.ctx, src.node, b.Height, b.ValidatorsHash)
	check(e)
	check(cmlight.Verify(src.anchor, src.vals, b, v, src.Trust, time.Now(), 20*time.Second, cmlight.DefaultTrustLevel))
	cs := tm.NewClientState(src.Chain, tm.Fraction{Numerator: 1, Denominator: 3}, src.Trust, src.Unbond, 30*time.Second, height(src.Chain, b.Height), mt.GetSDKSpecs(), []string{"upgrade", "upgradedIBCState"})
	check(cs.Validate())
	cons := tm.NewConsensusState(b.Time, mt.NewMerkleRoot(b.AppHash), b.NextValidatorsHash)
	check(cons.ValidateBasic())
	m, e := cl.NewMsgCreateClient(cs, cons, dst.Address)
	check(e)
	return []sdk.Msg{m}
}

func persist(file string, x receipt) error {
	b, e := json.MarshalIndent(x, "", "  ")
	if e != nil {
		return e
	}
	d := filepath.Dir(file)
	f, e := os.CreateTemp(d, ".pending-")
	if e != nil {
		return e
	}
	defer os.Remove(f.Name())
	if _, e = f.Write(b); e == nil {
		e = f.Sync()
	}
	if c := f.Close(); e == nil {
		e = c
	}
	if e != nil {
		return e
	}
	if e = os.Rename(f.Name(), file); e != nil {
		return e
	}
	dir, e := os.Open(d)
	if e != nil {
		return e
	}
	defer dir.Close()
	return dir.Sync()
}

func (r run) sendStep(step string, local *side, build func() []sdk.Msg) receipt {
	file := filepath.Join(r.dir, step+".json")
	rec := receipt{Chain: local.Chain, Address: local.Address}
	b, e := os.ReadFile(file)
	if e == nil {
		check(json.Unmarshal(b, &rec))
		require(rec.Chain == local.Chain && rec.Address == local.Address && len(rec.Tx.Hash) == 64, "wrong chain or signer in journal")
		_, e = hex.DecodeString(rec.Tx.Hash)
		check(e)
		if rec.Height > 0 {
			return rec
		}
	} else {
		require(os.IsNotExist(e), "cannot read journal: %v", e)
		msgs := build()
		cfg := tx.Config{ChainID: local.Chain, Address: local.Address, PublicKey: local.PublicKey, GasPrice: local.Price + local.Denom, MaxFee: "200000" + local.Denom, MaxGas: 6000000, Signer: r.signer, Broadcast: r.send}
		result, e := tx.SubmitRehearsal(r.ctx, local.node, cfg, msgs, func(t tx.Result) error { rec.Tx = t; return persist(file, rec) })
		fmt.Printf("%s %s gas %d fee %s hash %s\n", step, local.Chain, result.GasUsed, result.Fee, result.Hash)
		check(e)
		if !r.send {
			panic(stop{})
		}
		require(result.Broadcast, "transaction not accepted")
	}
	raw, e := hex.DecodeString(rec.Tx.Hash)
	check(e)
	var res *core.ResultTx
	for i := 0; i < 40; i++ {
		res, e = local.node.Tx(r.ctx, raw, false)
		if e == nil && res != nil {
			break
		}
		time.Sleep(time.Second * 2)
	}
	require(res != nil && e == nil, "awaiting receipt for %s: %v", rec.Tx.Hash, e)
	require(bytes.Equal(res.Hash, raw) && bytes.Equal(res.Tx.Hash(), raw) && res.Height > 0, "receipt mismatch")
	require(res.TxResult.Code == 0, "execution failed %d: %.500s", res.TxResult.Code, res.TxResult.Log)
	rec.Height = res.Height
	rec.Tx.Broadcast = true
	rec.Events = map[string]map[string]string{}
	for _, ev := range res.TxResult.Events {
		switch ev.Type {
		case "create_client", "connection_open_init", "connection_open_try", "channel_open_init", "channel_open_try", "send_packet", "write_acknowledgement", "acknowledge_packet", "recv_packet":
			fields := map[string]string{}
			for _, attr := range ev.Attributes {
				fields[attr.Key] = attr.Value
			}
			rec.Events[ev.Type] = fields
		}
	}
	check(persist(file, rec))
	fmt.Printf("%s committed at %d\n", step, res.Height)
	return rec
}

func (x receipt) attr(evt, key string) string {
	v := x.Events[evt][key]
	require(v != "", "missing committed %s/%s at %d", evt, key, x.Height)
	return v
}

func (r run) clients(a, b *side) {
	ca := r.sendStep("01-client", a, func() []sdk.Msg { return r.create(a, b) })
	a.client = ca.attr("create_client", "client_id")
	cb := r.sendStep("02-client", b, func() []sdk.Msg { return r.create(b, a) })
	b.client = cb.attr("create_client", "client_id")
	fmt.Println("clients", a.Chain, a.client, b.Chain, b.client)
}

func main() {
	defer func() {
		if v := recover(); v != nil {
			if s, ok := v.(stop); ok {
				if s.e == nil {
					return
				}
				fmt.Fprintln(os.Stderr, s.e)
				os.Exit(1)
			}
			panic(v)
		}
	}()
	peer := flag.String("peer", "", "provider or osmo-test-5")
	dir := flag.String("home", "", "private directory for wallets.json and per-path receipt journals")
	signer := flag.String("signer", "", "external test signer")
	send := flag.Bool("broadcast", false, "execute the next uncommitted actions through -through")
	through := flag.String("through", "clients", "last stage (clients, connection, channel or roundtrip)")
	flag.Parse()
	require(flag.NArg() == 0, "unexpected positional argument")
	require((*peer == "provider" || *peer == "osmo-test-5") && filepath.IsAbs(*dir), "need an absolute home and supported testnet peer")
	require(*through == "clients" || *through == "connection" || *through == "channel" || *through == "roundtrip", "unknown stage")
	raw, e := os.ReadFile(filepath.Join(*dir, "wallets.json"))
	check(e)
	wallets := map[string]wallet{}
	check(json.Unmarshal(raw, &wallets))
	lock, e := os.OpenFile(filepath.Join(*dir, "pair.lock"), os.O_CREATE|os.O_RDWR, 0600)
	check(e)
	defer lock.Close()
	check(syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB))
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	r := run{ctx, filepath.Join(*dir, *peer), *signer, *send}
	check(os.MkdirAll(r.dir, 0700))
	a, b := r.connect("pledge-2", wallets), r.connect(*peer, wallets)
	r.clients(a, b)
	if *through == "clients" {
		return
	}
	r.connections(a, b)
	if *through == "connection" {
		return
	}
	r.channels(a, b)
	if *through == "roundtrip" {
		r.roundtrip(a, b)
	}
}
