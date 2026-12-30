package comet38

import (
	"strings"
	"testing"

	"github.com/PFC-Validator/pledge-streamer/archive"
	"github.com/PFC-Validator/pledge-streamer/reader"
	abci "github.com/cometbft/cometbft/abci/types"
)

type testWrite struct{}

func (testWrite) GetKey() []byte      { return []byte("a") }
func (testWrite) GetStoreKey() string { return "bank" }
func (testWrite) GetValue() []byte    { return []byte("b") }
func (testWrite) GetDelete() bool     { return false }

func TestListenerOrdering(t *testing.T) {
	j, err := reader.OpenJournal(t.TempDir(), archive.Lane{Slug: "test", ChainID: "test-1", Incarnation: 1, AnchorHeight: 1, AnchorHash: strings.Repeat("11", 32)}, 2, []string{"bank"})
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	order := ""
	l := Listener[testWrite]{Journal: j, BeforeFinalize: func() { order += "f" }, AfterCommit: func(b reader.Batch) {
		if j.Latest().Height != b.Height || len(b.Changes) != 1 || string(b.Changes[0].Value) != "b" {
			t.Fatal("wrong publication")
		}
		order += "c"
	}}
	for h := int64(1); h <= 2; h++ {
		if err := l.ListenFinalizeBlock(t.Context(), abci.RequestFinalizeBlock{Height: h, Hash: make([]byte, 32)}, abci.ResponseFinalizeBlock{AppHash: make([]byte, 32)}); err != nil {
			t.Fatal(err)
		}
		if err := l.ListenCommit(t.Context(), abci.ResponseCommit{}, []testWrite{{}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.ListenCommit(t.Context(), abci.ResponseCommit{}, nil); err == nil || order != "ffc" {
		t.Fatal(order, err)
	}
}
