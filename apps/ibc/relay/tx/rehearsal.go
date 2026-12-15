package tx

import (
	"context"
	"errors"
	"reflect"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	codec "github.com/cosmos/cosmos-sdk/codec/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	tr "github.com/cosmos/ibc-go/v8/modules/apps/transfer/types"
	cl "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	cn "github.com/cosmos/ibc-go/v8/modules/core/03-connection/types"
	ch "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
)

// SubmitRehearsal is a separate allowlist for the three test networks. It never
// extends the production relay's signing policy. The caller pins each fork,
// serializes a dedicated account and journals the signed hash before dispatch.
func SubmitRehearsal(ctx context.Context, rpc RPC, cfg Config, msgs []sdk.Msg, record func(Result) error) (Result, error) {
	var n network
	var no Result
	switch cfg.ChainID {
	case ibc.Pledge2Chain:
		n = network{"terra", "uluna", false}
	case "provider":
		n = network{"cosmos", "uatom", false}
	case "osmo-test-5":
		n = network{"osmo", "uosmo", false}
	default:
		return no, errors.New("test networks only")
	}
	if e := cfg.validateNetwork(n); e != nil {
		return no, e
	}
	if len(msgs) < 1 || len(msgs) > 6 || cfg.Broadcast && record == nil {
		return no, errors.New("expected one journaled action with optional client updates")
	}
	var packed []*codec.Any
	for i, m := range msgs {
		if m == nil || reflect.ValueOf(m).Kind() != reflect.Ptr || reflect.ValueOf(m).IsNil() {
			return no, errors.New("invalid rehearsal message")
		}
		var signer string
		switch v := m.(type) {
		case *cl.MsgUpdateClient:
			if v.ClientMessage != nil && v.ClientMessage.TypeUrl == "/ibc.lightclients.tendermint.v1.Header" && i < len(msgs)-1 {
				signer = v.Signer
			}
		case *cl.MsgCreateClient:
			if v.ClientState != nil && v.ClientState.TypeUrl == "/ibc.lightclients.tendermint.v1.ClientState" {
				signer = v.Signer
			}
		case *cn.MsgConnectionOpenInit:
			signer = v.Signer
		case *cn.MsgConnectionOpenTry:
			signer = v.Signer
		case *cn.MsgConnectionOpenAck:
			signer = v.Signer
		case *cn.MsgConnectionOpenConfirm:
			signer = v.Signer
		case *ch.MsgChannelOpenInit:
			if v.PortId == "transfer" && v.Channel.Version == "ics20-1" && v.Channel.Ordering == ch.UNORDERED {
				signer = v.Signer
			}
		case *ch.MsgChannelOpenTry:
			if v.PortId == "transfer" && v.CounterpartyVersion == "ics20-1" && v.Channel.Ordering == ch.UNORDERED {
				signer = v.Signer
			}
		case *ch.MsgChannelOpenAck:
			if v.PortId == "transfer" && v.CounterpartyVersion == "ics20-1" {
				signer = v.Signer
			}
		case *ch.MsgChannelOpenConfirm:
			if v.PortId == "transfer" {
				signer = v.Signer
			}
		case *ch.MsgRecvPacket:
			if v.Packet.DestinationPort == "transfer" {
				signer = v.Signer
			}
		case *ch.MsgAcknowledgement:
			if v.Packet.SourcePort == "transfer" {
				signer = v.Signer
			}
		case *tr.MsgTransfer:
			if v.SourcePort == "transfer" && !v.Token.Amount.IsNil() && v.Token.Amount.IsPositive() && v.Token.Amount.IsUint64() && v.Token.Amount.Uint64() <= 1000 && v.Memo == "" {
				signer = v.Sender
			}
		}
		_, update := m.(*cl.MsgUpdateClient)
		if signer != cfg.Address || update != (i < len(msgs)-1) {
			return no, errors.New("rehearsal action or signer rejected")
		}
		a, e := codec.NewAnyWithValue(m)
		if e != nil {
			return no, e
		}
		packed = append(packed, a)
	}
	return submitPacked(ctx, rpc, cfg, n, packed, nil, record)
}

// SubmitMaintenance authorizes relay and refresh messages only on test networks.
func SubmitMaintenance(ctx context.Context, rpc RPC, cfg Config, msgs []sdk.Msg, record func(Result) error) (Result, error) {
	var no Result
	n, ok := map[string]network{ibc.Pledge2Chain: {"terra", "uluna", false}, "provider": {"cosmos", "uatom", false}, "osmo-test-5": {"osmo", "uosmo", false}}[cfg.ChainID]
	if !ok || len(msgs) == 0 || len(msgs) > 6 || record == nil {
		return no, errors.New("invalid maintenance request")
	}
	if err := cfg.validateNetwork(n); err != nil {
		return no, err
	}
	var packed []*codec.Any
	if _, refresh := msgs[len(msgs)-1].(*cl.MsgUpdateClient); refresh {
		for _, m := range msgs {
			v, ok := m.(*cl.MsgUpdateClient)
			if !ok || v == nil || v.Signer != cfg.Address || v.ClientMessage == nil || v.ClientMessage.TypeUrl != "/ibc.lightclients.tendermint.v1.Header" {
				return no, errors.New("invalid client refresh")
			}
			a, e := codec.NewAnyWithValue(v)
			if e != nil {
				return no, e
			}
			packed = append(packed, a)
		}
	} else {
		var err error
		packed, err = pack(msgs, cfg.Address)
		if err != nil {
			return no, err
		}
	}
	return submitPacked(ctx, rpc, cfg, n, packed, nil, record)
}

// Retain the conservative allowance for small or first-account operations.
// For large validator sets a full 2x margin can reject a 1M gas update
// even when 50% plus 100k fits. The caller still enforces both ceilings,
// and repeats simulation with the exact fee before signing.
func testGasLimit(used, limit uint64) uint64 {
	if full := used*2 + 100_000; full <= limit {
		return full
	}
	return used + (used+1)/2 + 100_000
}
