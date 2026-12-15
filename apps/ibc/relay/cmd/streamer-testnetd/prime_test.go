package main

import (
	"context"
	"testing"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc/native"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	rpc "github.com/cometbft/cometbft/rpc/client/http"
	ct "github.com/cometbft/cometbft/rpc/core/types"
)

func TestPrimeGuard(t *testing.T) {
	for _, source := range []string{h, o} {
		pin, _ := native.ForChain(source)
		n := node{remote: new(rpc.HTTP), config: tx.Config{ChainID: source}}
		if err := n.prepareCutover(pin); err != nil || n.cutover.Height != 0 {
			t.Fatal("compiled pin enabled early refresh", err)
		}
		pin.Height++
		if err := n.prepareCutover(pin); err != nil || n.cutover != pin {
			t.Fatal("mounted pin unavailable", err)
		}
		n.embedded = new(relay.Embedded)
		if n.prepareCutover(pin) == nil {
			t.Fatal("embedded source enabled priming")
		}
		n.embedded = nil
		pin.Chain = p
		if n.prepareCutover(pin) == nil {
			t.Fatal("wrong network")
		}
	}
	d := new(fleet)
	for _, r := range paths {
		if d.reservePrime(r) != nil || d.reservePrime(r) == nil || d.reservePrime(path{r.b, r.a}) != nil {
			t.Fatal("wrong bound", r)
		}
	}
}

type wrongAnchor struct{ backend }

func (wrongAnchor) Commit(context.Context, *int64) (*ct.ResultCommit, error) {
	return &ct.ResultCommit{}, nil
}

func TestPrimeRequiresCheckpoint(t *testing.T) {
	pin, _ := native.ForChain(h)
	n := node{backend: wrongAnchor{}, cutover: pin}
	if n.verifyCutover(t.Context(), pin.Height-1) == nil || n.verifyCutover(t.Context(), pin.Height+5) == nil {
		t.Fatal("accepted missing checkpoint")
	}
}
