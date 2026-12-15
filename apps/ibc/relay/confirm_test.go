package relay

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	abci "github.com/cometbft/cometbft/abci/types"
	ctypes "github.com/cometbft/cometbft/rpc/core/types"
	cm "github.com/cometbft/cometbft/types"
)

type testBlocks struct{ code uint32 }

func (b testBlocks) Block(ctx context.Context, h *int64) (*ctypes.ResultBlock, error) {
	block := &cm.Block{Header: cm.Header{Height: *h, ChainID: "phoenix-1"}}
	if *h == 24 {
		block.Txs = cm.Txs{cm.Tx("unrelated"), cm.Tx("submitted")}
	}
	return &ctypes.ResultBlock{Block: block}, nil
}
func (b testBlocks) BlockResults(ctx context.Context, h *int64) (*ctypes.ResultBlockResults, error) {
	return &ctypes.ResultBlockResults{Height: *h, TxsResults: []*abci.ExecTxResult{{Code: 4}, {Code: b.code}}}, nil
}

func TestConfirmation(t *testing.T) {
	for _, tt := range []struct {
		raw    string
		code   uint32
		status string
	}{{"submitted", 0, "committed"}, {"submitted", 8, "failed"}, {"missing", 0, "window_closed_unconfirmed"}} {
		l, err := openLedger(filepath.Join(t.TempDir(), "journal"), "phoenix-1", "account", 3)
		if err != nil {
			t.Fatal(err)
		}
		defer l.lock.Close()
		hash := fmt.Sprintf("%X", cm.Tx(tt.raw).Hash())
		if err = l.reserve("key", tx.Result{TimeoutHeight: 42, Hash: hash}); err != nil {
			t.Fatal(err)
		}
		if err = l.confirm(t.Context(), testBlocks{}, 23); err != nil || l.Pending == "" {
			t.Fatal("premature unlock", err)
		}
		if err = l.confirm(t.Context(), testBlocks{tt.code}, 43); err != nil || l.Pending != "" || l.Outcomes["key"].Status != tt.status || l.Outcomes["key"].Code != tt.code {
			t.Fatal("wrong outcome", err, l.Outcomes)
		}
	}
}
func TestQueueSurvivesObserverEviction(t *testing.T) {
	file := filepath.Join(t.TempDir(), "queue")
	l, err := openLedger(file, "phoenix-1", "test", 1)
	if err != nil {
		t.Fatal(err)
	}
	r := example(t, "phoenix-1").Routes[0]
	j := Job{"timeout", ibc.Event{Src: r.A, Dst: r.B, Kind: ibc.Send, Height: 20, Sequence: "12"}}
	empty := ibc.Snapshot{}
	if _, err = l.track(r, empty, empty, []Job{j}); err != nil {
		t.Fatal(err)
	}
	l.lock.Close()
	l, err = openLedger(file, "phoenix-1", "test", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer l.lock.Close()
	if got, err := l.track(r, empty, empty, nil); err != nil || len(got) != 1 || got[0].id() != j.id() {
		t.Fatal(err, got)
	}
	end := j.Hint
	end.Kind = ibc.Acknowledge
	if got, err := l.track(r, ibc.Snapshot{Events: []ibc.Event{end}}, empty, nil); err != nil || len(got) != 0 {
		t.Fatal(err, got)
	}
}
