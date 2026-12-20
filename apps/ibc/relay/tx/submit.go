// Package tx simulates and optionally submits a single IBC packet transaction.
// Serialize calls per signer until the preceding transaction commits or expires.
package tx

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"

	"cosmossdk.io/math"
	cbytes "github.com/cometbft/cometbft/libs/bytes"
	"github.com/cometbft/cometbft/rpc/client"
	core "github.com/cometbft/cometbft/rpc/core/types"
	cmt "github.com/cometbft/cometbft/types"
	codec "github.com/cosmos/cosmos-sdk/codec/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	"github.com/cosmos/cosmos-sdk/types/bech32"
	txtypes "github.com/cosmos/cosmos-sdk/types/tx"
	"github.com/cosmos/cosmos-sdk/types/tx/signing"
	auth "github.com/cosmos/cosmos-sdk/x/auth/types"
	clients "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	channel "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
)

type RPC interface {
	Status(context.Context) (*core.ResultStatus, error)
	ABCIQueryWithOptions(context.Context, string, cbytes.HexBytes, client.ABCIQueryOptions) (*core.ResultABCIQuery, error)
	BroadcastTxSync(context.Context, cmt.Tx) (*core.ResultBroadcastTx, error)
}

type Config struct {
	BatchSize int    `json:"batch_size,omitempty"`
	ChainID   string `json:"chain_id"`
	Address   string `json:"address"`
	PublicKey string `json:"public_key,omitempty"`
	GasPrice  string `json:"gas_price"`
	MaxFee    string `json:"max_fee"`
	MaxGas    uint64 `json:"max_gas"`
	Signer    string `json:"signer,omitempty"`
	Broadcast bool   `json:"broadcast"`
}

const ValidBlocks = 20

type Result struct {
	GasUsed       uint64 `json:"gas_used"`
	GasLimit      uint64 `json:"gas_limit"`
	Sequence      uint64 `json:"sequence"`
	TimeoutHeight uint64 `json:"timeout_height"`
	Fee           string `json:"fee"`
	Hash          string `json:"hash,omitempty"`
	Broadcast     bool   `json:"broadcast"` // Accepted by CheckTx. Inclusion must be tracked separately.
}

var pricePattern = regexp.MustCompile(`^[0-9]{1,32}(\.[0-9]{1,18})?[a-z]+$`)
var feePattern = regexp.MustCompile(`^[0-9]{1,45}[a-z]+$`)

func (c Config) Validate() error {
	if c.BatchSize < 0 || c.BatchSize > MaxBatch {
		return errors.New("invalid batch size")
	}
	n, ok := networks[c.ChainID]
	if !ok {
		return errors.New("unsupported destination chain")
	}
	return c.validateNetwork(n)
}

func (c Config) validateNetwork(n network) error {
	prefix, addr, err := bech32.DecodeAndConvert(c.Address)
	if err != nil || prefix != n.prefix || len(addr) != 20 {
		return errors.New("invalid relayer address or prefix")
	}
	if c.PublicKey != "" {
		if _, _, err := n.publicKey(c, &auth.BaseAccount{Address: c.Address}); err != nil {
			return err
		}
	}
	if c.Broadcast && !filepath.IsAbs(c.Signer) {
		return errors.New("broadcast requires an absolute signer path")
	}
	if c.MaxGas == 0 || c.MaxGas > 100_000_000 || !pricePattern.MatchString(c.GasPrice) || !feePattern.MatchString(c.MaxFee) {
		return errors.New("invalid gas or fee limits")
	}
	price, err := sdk.ParseDecCoin(c.GasPrice)
	if err != nil || !price.IsPositive() || price.Denom != n.denom {
		return errors.New("invalid native gas price")
	}
	cap, err := sdk.ParseCoinNormalized(c.MaxFee)
	if err != nil || !cap.IsPositive() || cap.Denom != n.denom {
		return errors.New("invalid native fee cap")
	}
	return nil
}

func pack(msgs []sdk.Msg, address string) ([]*codec.Any, error) {
	if len(msgs) == 0 || len(msgs) > 32 {
		return nil, errors.New("expected client updates followed by a single packet")
	}
	var out []*codec.Any
	for i, msg := range msgs {
		var signer string
		var update bool
		switch m := msg.(type) {
		case *clients.MsgUpdateClient:
			update = true
			if m != nil && m.ClientMessage != nil && m.ClientMessage.TypeUrl == "/ibc.lightclients.tendermint.v1.Header" {
				signer = m.Signer
			}
		case *channel.MsgRecvPacket:
			if m != nil {
				signer = m.Signer
			}
		case *channel.MsgAcknowledgement:
			if m != nil {
				signer = m.Signer
			}
		case *channel.MsgTimeout:
			if m != nil {
				signer = m.Signer
			}
		}
		if signer != address || update != (i < len(msgs)-1) {
			return nil, errors.New("unexpected message, ordering or signer")
		}
		a, err := codec.NewAnyWithValue(msg)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, nil
}

const accountPath = "/cosmos.auth.v1beta1.Query/AccountInfo"
const simulatePath = "/cosmos.tx.v1beta1.Service/Simulate"

func query(ctx context.Context, rpc RPC, path string, req interface{ Marshal() ([]byte, error) }, resp interface{ Unmarshal([]byte) error }) error {
	b, err := req.Marshal()
	if err != nil {
		return err
	}
	res, err := rpc.ABCIQueryWithOptions(ctx, path, b, client.ABCIQueryOptions{})
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	if res == nil || res.Response.Code != 0 || len(res.Response.Value) == 0 {
		if res != nil {
			return fmt.Errorf("%s failed, ABCI code %d", path, res.Response.Code)
		}
		return fmt.Errorf("%s empty response", path)
	}
	return resp.Unmarshal(res.Response.Value)
}

func simulate(ctx context.Context, rpc RPC, raw *txtypes.TxRaw, msgs []*codec.Any) (uint64, error) {
	b, err := raw.Marshal()
	if err != nil {
		return 0, err
	}
	var resp txtypes.SimulateResponse
	if err := query(ctx, rpc, simulatePath, &txtypes.SimulateRequest{TxBytes: b}, &resp); err != nil {
		return 0, err
	}
	if resp.GasInfo == nil || resp.GasInfo.GasUsed == 0 || resp.Result == nil || len(resp.Result.MsgResponses) != len(msgs) {
		return 0, errors.New("incomplete packet simulation")
	}
	for i, msg := range msgs {
		if i != len(msgs)-1 && msg.TypeUrl == updateURL {
			continue
		}
		reply := resp.Result.MsgResponses[i]
		// All three IBC channel response messages have Result as field 1.
		var response channel.MsgRecvPacketResponse
		if reply == nil || reply.TypeUrl != msg.TypeUrl+"Response" {
			return 0, errors.New("unexpected transaction response")
		}
		switch msgs[i].TypeUrl {
		case "/ibc.core.channel.v1.MsgRecvPacket", "/ibc.core.channel.v1.MsgAcknowledgement", "/ibc.core.channel.v1.MsgTimeout":
			if response.Unmarshal(reply.Value) != nil || response.Result != channel.SUCCESS {
				return 0, errors.New("packet simulation did not succeed (possibly already relayed)")
			}
		}
	}
	return resp.GasInfo.GasUsed, nil
}

// Submit never invokes an external signer in simulation mode. After signing,
// Hash is populated even on ambiguous transport errors so callers can reconcile.
func Submit(ctx context.Context, rpc RPC, cfg Config, msgs []sdk.Msg) (Result, error) {
	return SubmitReserved(ctx, rpc, cfg, msgs, nil)
}

// SubmitReserved runs reserve after simulation, immediately before invoking
// the signer in broadcast mode. Reservations must survive ambiguous failures.
func SubmitReserved(ctx context.Context, rpc RPC, cfg Config, msgs []sdk.Msg, reserve func(Result) error) (out Result, err error) {
	if err = cfg.Validate(); err != nil {
		return out, err
	}
	packed, err := pack(msgs, cfg.Address)
	if err != nil {
		return out, err
	}
	return submitPacked(ctx, rpc, cfg, networks[cfg.ChainID], packed, reserve, nil)
}

func submitPacked(ctx context.Context, rpc RPC, cfg Config, n network, packed []*codec.Any, reserve func(Result) error, record func(Result) error) (out Result, err error) {
	return submitMode(ctx, rpc, cfg, n, packed, reserve, record, 0)
}

// Probe simulates once with a preselected fee and gas ceiling. This entry
// point never accepts signing credentials or a broadcast configuration.
func Probe(ctx context.Context, rpc RPC, cfg Config, msgs []sdk.Msg, gas uint64) (Result, error) {
	if cfg.Broadcast || cfg.Signer != "" || gas == 0 || gas > cfg.MaxGas {
		return Result{}, errors.New("invalid simulation-only policy")
	}
	if err := cfg.Validate(); err != nil {
		return Result{}, err
	}
	packed, err := pack(msgs, cfg.Address)
	if err != nil {
		return Result{}, err
	}
	return submitMode(ctx, rpc, cfg, networks[cfg.ChainID], packed, nil, nil, gas)
}
func submitMode(ctx context.Context, rpc RPC, cfg Config, n network, packed []*codec.Any, reserve, record func(Result) error, probeGas uint64) (out Result, err error) {
	status, err := rpc.Status(ctx)
	if err != nil {
		return out, err
	}
	if status == nil || status.NodeInfo.Network != cfg.ChainID || status.SyncInfo.CatchingUp || status.SyncInfo.LatestBlockHeight < 1 {
		return out, errors.New("wrong chain or unavailable head")
	}
	out.TimeoutHeight = uint64(status.SyncInfo.LatestBlockHeight) + ValidBlocks
	var a auth.QueryAccountInfoResponse
	if err = query(ctx, rpc, accountPath, &auth.QueryAccountInfoRequest{Address: cfg.Address}, &a); err != nil {
		return out, err
	}
	pk, key, err := n.publicKey(cfg, a.Info)
	if err != nil {
		return out, err
	}
	out.Sequence = a.Info.Sequence
	body := txtypes.TxBody{Messages: packed, TimeoutHeight: out.TimeoutHeight}
	mode := &txtypes.ModeInfo{Sum: &txtypes.ModeInfo_Single_{Single: &txtypes.ModeInfo_Single{Mode: signing.SignMode_SIGN_MODE_DIRECT}}}
	info := txtypes.AuthInfo{SignerInfos: []*txtypes.SignerInfo{{PublicKey: pk, ModeInfo: mode, Sequence: out.Sequence}}, Fee: &txtypes.Fee{GasLimit: cfg.MaxGas}}
	raw := txtypes.TxRaw{Signatures: [][]byte{make([]byte, 64)}}
	if raw.BodyBytes, err = body.Marshal(); err != nil {
		return out, err
	}
	if probeGas != 0 {
		out.GasLimit = probeGas
	} else {
		if raw.AuthInfoBytes, err = info.Marshal(); err != nil {
			return out, err
		}
		if out.GasUsed, err = simulate(ctx, rpc, &raw, packed); err != nil {
			return out, err
		}
		if out.GasUsed > cfg.MaxGas {
			return out, errors.New("simulated gas exceeds limit")
		}
		out.GasLimit = (out.GasUsed*5 + 3) / 4
		// Rehearsal nodes can understate gas for account initialization and store writes.
		// Keep both ceilings and the exact-fee simulation, including for new accounts.
		if record != nil && reserve == nil {
			out.GasLimit = testGasLimit(out.GasUsed, cfg.MaxGas)
		}
	}
	if out.GasLimit > cfg.MaxGas {
		return out, errors.New("adjusted gas exceeds limit")
	}
	price, _ := sdk.ParseDecCoin(cfg.GasPrice)
	cap, _ := sdk.ParseCoinNormalized(cfg.MaxFee)
	coin := sdk.NewCoin(price.Denom, price.Amount.MulInt(math.NewIntFromUint64(out.GasLimit)).Ceil().TruncateInt())
	out.Fee = coin.String()
	if coin.Amount.GT(cap.Amount) {
		return out, errors.New("fee exceeds cap")
	}
	if !cfg.Broadcast && probeGas == 0 {
		return out, nil
	}
	info.Fee = &txtypes.Fee{Amount: sdk.NewCoins(coin), GasLimit: out.GasLimit}
	if raw.AuthInfoBytes, err = info.Marshal(); err != nil {
		return out, err
	}
	// Recheck with the exact fee and the latest chain state before requesting a signature.
	used, err := simulate(ctx, rpc, &raw, packed)
	if err != nil {
		return out, err
	}
	if used > out.GasLimit {
		return out, errors.New("gas changed during simulation")
	}
	if probeGas != 0 {
		out.GasUsed = used
		return out, nil
	}
	doc := txtypes.SignDoc{BodyBytes: raw.BodyBytes, AuthInfoBytes: raw.AuthInfoBytes, ChainId: cfg.ChainID, AccountNumber: a.Info.AccountNumber}
	signBytes, err := doc.Marshal()
	if err != nil {
		return out, err
	}
	if reserve != nil {
		if err = reserve(out); err != nil {
			return out, err
		}
	}
	if raw.Signatures[0], err = n.sign(ctx, cfg.Signer, signBytes, key); err != nil {
		return out, err
	}
	b, err := raw.Marshal()
	if err != nil {
		return out, err
	}
	hash := cmt.Tx(b).Hash()
	out.Hash = fmt.Sprintf("%X", hash)
	if record != nil {
		if err = record(out); err != nil {
			return out, err
		}
	}
	res, err := rpc.BroadcastTxSync(ctx, b)
	if err != nil {
		return out, err
	}
	if res == nil || !bytes.Equal(res.Hash, hash) {
		return out, errors.New("missing or mismatched transaction hash")
	}
	if res.Code != 0 {
		return out, fmt.Errorf("CheckTx failed with code %d", res.Code)
	}
	out.Broadcast = true
	return out, nil
}
