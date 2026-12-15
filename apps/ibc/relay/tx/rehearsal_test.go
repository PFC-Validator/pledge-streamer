package tx

import (
	"context"
	sdk "github.com/cosmos/cosmos-sdk/types"
	tr "github.com/cosmos/ibc-go/v8/modules/apps/transfer/types"
	cl "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	"testing"
)

func TestRehearsalRejectsProductionAndOutOfScope(t *testing.T) {
	f := newFixture(t, "osmosis-1")
	cfg := f.cfg
	refuse := func(msgs []sdk.Msg) {
		t.Helper()
		if _, err := SubmitRehearsal(context.Background(), nil, cfg, msgs, nil); err == nil {
			t.Fatal("action unexpectedly authorized")
		}
	}
	transfer := tr.NewMsgTransfer("transfer", "channel-3", sdk.NewInt64Coin("uosmo", 1000), cfg.Address, "receiver", cl.ZeroHeight(), 100, "")
	msgs := []sdk.Msg{transfer}
	refuse(msgs)
	cfg.ChainID = "osmo-test-5"
	if cfg.Validate() == nil {
		t.Fatal("ordinary relay accepted testnet")
	}
	refuse(append(msgs, transfer))
	transfer.Token = sdk.NewInt64Coin("uosmo", 1001)
	refuse(msgs)
	transfer.Token = sdk.NewInt64Coin("uosmo", 1000)
	transfer.Memo = "unexpected"
	refuse(msgs)
	transfer.Memo = ""
	cfg.Broadcast = true
	cfg.Signer = "/test"
	refuse(msgs)
}

func TestTestnetGasMargin(t *testing.T) {
	for _, v := range []struct{ used, want uint64 }{{90184, 280368}, {950000, 2000000}, {1043686, 1665529}, {1266667, 2000001}} {
		if got := testGasLimit(v.used, 2_000_000); got != v.want {
			t.Fatalf("used %d got %d want %d", v.used, got, v.want)
		}
	}
}
