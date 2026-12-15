package comet38

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/signals"
	"github.com/cometbft/cometbft/types"
)

func TestObserve(t *testing.T) {
	called := 0
	f := signals.NewFeed("example", func(h int64, data json.RawMessage) ([]byte, error) {
		called++
		if h != 9 || !json.Valid(data) {
			t.Fatalf("%d %s", h, data)
		}
		return []byte("[]"), nil
	})
	b := &types.Block{}
	b.Height = 9
	e := types.EventDataNewBlock{Block: b}
	Observe(f, e, time.Now())
	b.ChainID = "example"
	Observe(f, e, time.Now())
	if called != 1 {
		t.Fatal(called)
	}
}
