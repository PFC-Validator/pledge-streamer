package tx

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"

	cbytes "github.com/cometbft/cometbft/libs/bytes"
	"github.com/cometbft/cometbft/rpc/client"
	core "github.com/cometbft/cometbft/rpc/core/types"
	cmt "github.com/cometbft/cometbft/types"
	codec "github.com/cosmos/cosmos-sdk/codec/types"
	"github.com/cosmos/cosmos-sdk/crypto/keys/secp256k1"
	sdk "github.com/cosmos/cosmos-sdk/types"
	"github.com/cosmos/cosmos-sdk/types/bech32"
	txtypes "github.com/cosmos/cosmos-sdk/types/tx"
	auth "github.com/cosmos/cosmos-sdk/x/auth/types"
	clients "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	channel "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	secp "github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/decred/dcrd/dcrec/secp256k1/v4/ecdsa"
)

type fixture struct {
	t                       *testing.T
	cfg                     Config
	account                 auth.BaseAccount
	msgs                    []sdk.Msg
	simulations, broadcasts int
	simulated               channel.ResponseResultType
	checkCode               uint32
	doc                     []byte
}

func newFixture(t *testing.T, chain string) *fixture {
	n := networks[chain]
	pub := secp.PrivKeyFromBytes([]byte{1}).PubKey()
	key := &secp256k1.PubKey{Key: pub.SerializeCompressed()}
	pk, err := codec.NewAnyWithValue(key)
	if err != nil {
		t.Fatal(err)
	}
	addr := []byte(key.Address())
	if n.ethereum {
		pk.TypeUrl = injKeyURL
		// Known address for the generator point, independent of our derivation.
		addr, _ = hex.DecodeString("7e5f4552091a69125d5dfcb7b8c2659029395bdf")
	}
	address, err := bech32.ConvertAndEncode(n.prefix, addr)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{ChainID: chain, Address: address, GasPrice: "0.025" + n.denom, MaxFee: "10000" + n.denom, MaxGas: 500000}
	a := auth.BaseAccount{Address: address, AccountNumber: 42, Sequence: 9, PubKey: pk}
	update := &clients.MsgUpdateClient{Signer: address, ClientMessage: &codec.Any{TypeUrl: "/ibc.lightclients.tendermint.v1.Header"}}
	return &fixture{t: t, cfg: cfg, account: a, msgs: []sdk.Msg{update, &channel.MsgRecvPacket{Signer: address}}, simulated: channel.SUCCESS}
}

func (f *fixture) Status(context.Context) (*core.ResultStatus, error) {
	s := new(core.ResultStatus)
	s.NodeInfo.Network = f.cfg.ChainID
	s.SyncInfo.LatestBlockHeight = 100
	return s, nil
}

func (f *fixture) ABCIQueryWithOptions(_ context.Context, path string, data cbytes.HexBytes, _ client.ABCIQueryOptions) (*core.ResultABCIQuery, error) {
	res := new(core.ResultABCIQuery)
	var err error
	switch path {
	case accountPath:
		var req auth.QueryAccountInfoRequest
		if req.Unmarshal(data) != nil || req.Address != f.cfg.Address {
			f.t.Fatal("wrong account query")
		}
		res.Response.Value, err = (&auth.QueryAccountInfoResponse{Info: &f.account}).Marshal()
	case simulatePath:
		f.simulations++
		var req txtypes.SimulateRequest
		var raw txtypes.TxRaw
		var body txtypes.TxBody
		var info txtypes.AuthInfo
		if req.Unmarshal(data) != nil || raw.Unmarshal(req.TxBytes) != nil || body.Unmarshal(raw.BodyBytes) != nil || info.Unmarshal(raw.AuthInfoBytes) != nil {
			f.t.Fatal("bad simulation payload")
		}
		if len(body.Messages) != 2 || body.TimeoutHeight != 120 || !bytes.Equal(raw.Signatures[0], make([]byte, 64)) || info.SignerInfos[0].Sequence != 9 ||
			info.SignerInfos[0].PublicKey.TypeUrl != f.account.PubKey.TypeUrl {
			f.t.Fatal("unexpected simulated tx")
		}
		if f.simulations == 2 {
			if info.Fee.Amount.String() != "3126"+networks[f.cfg.ChainID].denom || info.Fee.GasLimit != 125002 {
				f.t.Fatal("wrong fee")
			}
			doc := txtypes.SignDoc{BodyBytes: raw.BodyBytes, AuthInfoBytes: raw.AuthInfoBytes, ChainId: f.cfg.ChainID, AccountNumber: 42}
			f.doc, err = doc.Marshal()
			if err != nil {
				f.t.Fatal(err)
			}
		}
		var reply sdk.Msg = &channel.MsgRecvPacketResponse{Result: f.simulated}
		if body.Messages[1].TypeUrl == "/ibc.core.channel.v1.MsgTimeout" {
			reply = &channel.MsgTimeoutResponse{Result: f.simulated}
		}
		result, err := codec.NewAnyWithValue(reply)
		if err != nil {
			f.t.Fatal(err)
		}
		resp := &txtypes.SimulateResponse{GasInfo: &sdk.GasInfo{GasUsed: 100001}, Result: &sdk.Result{MsgResponses: []*codec.Any{{}, result}}}
		res.Response.Value, err = resp.Marshal()
	default:
		f.t.Fatal("unexpected query")
	}
	return res, err
}

func (f *fixture) BroadcastTxSync(_ context.Context, b cmt.Tx) (*core.ResultBroadcastTx, error) {
	f.broadcasts++
	var raw txtypes.TxRaw
	if raw.Unmarshal(b) != nil || bytes.Equal(raw.Signatures[0], make([]byte, 64)) {
		f.t.Fatal("missing signature")
	}
	return &core.ResultBroadcastTx{Hash: b.Hash(), Code: f.checkCode}, nil
}

func TestSimulationOnly(t *testing.T) {
	for chain, n := range networks {
		f := newFixture(t, chain)
		f.cfg.Signer = "/must-not-run"
		res, err := SubmitReserved(t.Context(), f, f.cfg, f.msgs, func(Result) error { t.Fatal("simulation reserved a fee"); return nil })
		if err != nil || res.GasUsed != 100001 || res.GasLimit != 125002 || res.Fee != "3126"+n.denom || res.Broadcast || res.Hash != "" || f.simulations != 1 || f.broadcasts != 0 {
			t.Fatalf("%s: %+v %v", chain, res, err)
		}
	}
}

func TestReservedBroadcast(t *testing.T) {
	for chain := range networks {
		for _, code := range []uint32{0, 7} {
			f := newFixture(t, chain)
			f.checkCode = code
			f.cfg.Broadcast = true
			f.cfg.Signer = filepath.Join(t.TempDir(), "signer")
			if err := os.WriteFile(f.cfg.Signer, []byte("#!/bin/sh\ncat > \"$0.doc\"\ncat \"$0.sig\"\n"), 0700); err != nil {
				t.Fatal(err)
			}
			res, err := SubmitReserved(t.Context(), f, f.cfg, f.msgs, func(r Result) error {
				if f.simulations != 2 || f.broadcasts != 0 || r.Sequence != 9 || r.TimeoutHeight != 120 || r.Fee == "" {
					t.Fatal("incorrect reservation")
				}
				hash := sha256.Sum256(f.doc)
				digest := hash[:]
				if chain == "injective-1" {
					digest = keccak(f.doc)
				}
				sig := ecdsa.SignCompact(secp.PrivKeyFromBytes([]byte{1}), digest, false)[1:]
				return os.WriteFile(f.cfg.Signer+".sig", sig, 0600)
			})
			got, readErr := os.ReadFile(f.cfg.Signer + ".doc")
			if readErr != nil || !bytes.Equal(got, f.doc) || (err == nil) != (code == 0) || res.Broadcast != (code == 0) || f.broadcasts != 1 || len(res.Hash) != 64 {
				t.Fatalf("%s, code %d: %+v %v %v", chain, code, res, err, readErr)
			}
		}
	}
}

func TestRejectUnsafeSubmissions(t *testing.T) {
	cases := map[string]func(*fixture){
		"fee cap":      func(f *fixture) { f.cfg.MaxFee = "3125uluna" },
		"gas cap":      func(f *fixture) { f.cfg.MaxGas = 125001 },
		"wrong prefix": func(f *fixture) { f.cfg.Address = newFixture(t, "osmosis-1").cfg.Address },
		"wrong chain":  func(f *fixture) { f.cfg.ChainID = "terra-2" },
		"wrong denom":  func(f *fixture) { f.cfg.GasPrice = "1inj" },
		"key mismatch": func(f *fixture) {
			f.cfg.PublicKey = hex.EncodeToString(secp.PrivKeyFromBytes([]byte{2}).PubKey().SerializeCompressed())
		},
		"account mismatch":   func(f *fixture) { f.account.Address = "different" },
		"duplicate":          func(f *fixture) { f.simulated = channel.NOOP },
		"unexpected msg":     func(f *fixture) { f.msgs[1] = &clients.MsgCreateClient{} },
		"wrong signer":       func(f *fixture) { f.msgs[1] = &channel.MsgTimeout{Signer: "different"} },
		"update only":        func(f *fixture) { f.msgs = f.msgs[:1] },
		"unavailable signer": func(f *fixture) { f.cfg.Signer = "" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, "phoenix-1")
			f.cfg.Broadcast = true
			f.cfg.Signer = "/must-not-run"
			mutate(f)
			_, err := SubmitReserved(t.Context(), f, f.cfg, f.msgs, func(Result) error { t.Fatal("unsafe reservation"); return nil })
			if err == nil || f.broadcasts != 0 {
				t.Fatal("expected rejection")
			}
		})
	}
	f := newFixture(t, "phoenix-1")
	f.cfg.Broadcast = true
	f.cfg.Signer = "/must-not-run"
	stopped := errors.New("journal refused reservation")
	_, err := SubmitReserved(t.Context(), f, f.cfg, f.msgs, func(Result) error { return stopped })
	if !errors.Is(err, stopped) || f.broadcasts != 0 {
		t.Fatal("reservation was ignored")
	}
}

func TestRejectBadSignerOutput(t *testing.T) {
	f := newFixture(t, "injective-1")
	f.cfg.Broadcast = true
	f.cfg.Signer = filepath.Join(t.TempDir(), "signer")
	if err := os.WriteFile(f.cfg.Signer, []byte("#!/bin/sh\ncat >/dev/null\ncat \"$0.sig\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	for _, size := range []int{0, 63, 64, 65, 1024} {
		f.simulations = 0
		if err := os.WriteFile(f.cfg.Signer+".sig", make([]byte, size), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := Submit(t.Context(), f, f.cfg, f.msgs); err == nil || f.simulations != 2 || f.broadcasts != 0 {
			t.Fatalf("accepted invalid signature (%d bytes)", size)
		}
	}
}

func TestFirstUsePublicKey(t *testing.T) {
	for chain, n := range networks {
		f := newFixture(t, chain)
		expected := f.account.PubKey
		f.account.PubKey = nil
		if _, _, err := n.publicKey(f.cfg, &f.account); err == nil {
			t.Fatal("accepted missing key")
		}
		f.cfg.PublicKey = hex.EncodeToString(secp.PrivKeyFromBytes([]byte{1}).PubKey().SerializeCompressed())
		if err := f.cfg.Validate(); err != nil {
			t.Fatal(err)
		}
		actual, _, err := n.publicKey(f.cfg, &f.account)
		if err != nil || actual.TypeUrl != expected.TypeUrl || !bytes.Equal(actual.Value, expected.Value) {
			t.Fatalf("wrong public key for %s: %v", chain, err)
		}
	}
}

func TestOnePassUnsignedProbe(t *testing.T) {
	for _, chain := range []string{"phoenix-1", "secret-4"} {
		f := newFixture(t, chain)
		got, e := Probe(t.Context(), f, f.cfg, f.msgs, 250000)
		if e != nil || got.Fee != "6250"+networks[chain].denom || got.GasUsed != 100001 || f.simulations != 1 || f.broadcasts != 0 || got.Broadcast {
			t.Fatalf("%+v %v", got, e)
		}
		f.cfg.Broadcast = true
		if _, e := Probe(t.Context(), f, f.cfg, f.msgs, 250000); e == nil {
			t.Fatal("live probe")
		}
		f.cfg.Broadcast = false
		if _, e := Probe(t.Context(), f, f.cfg, f.msgs, 500000); e == nil || f.simulations != 1 {
			t.Fatal("fee cap missed")
		}
	}
}

func TestTimeoutReservation(t *testing.T) {
	stop := errors.New("stop before signing")
	for chain := range networks {
		for _, result := range []channel.ResponseResultType{channel.SUCCESS, channel.NOOP} {
			f := newFixture(t, chain)
			f.cfg.Broadcast = true
			f.cfg.Signer = "/must-not-run"
			f.msgs[1] = &channel.MsgTimeout{Signer: f.cfg.Address}
			f.simulated = result
			reservations := 0
			_, err := SubmitReserved(t.Context(), f, f.cfg, f.msgs, func(r Result) error {
				reservations++
				return stop
			})
			if result == channel.SUCCESS {
				if !errors.Is(err, stop) || f.simulations != 2 || reservations != 1 {
					t.Fatalf("%s timeout failed before exact-fee reservation: %v", chain, err)
				}
			} else if err == nil || reservations != 0 {
				t.Fatalf("%s reserved a no-op timeout", chain)
			}
			if f.broadcasts != 0 {
				t.Fatal("unexpected broadcast")
			}
		}
	}
}
