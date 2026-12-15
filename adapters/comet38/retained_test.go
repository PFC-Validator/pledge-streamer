package comet38

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc/native"
	"github.com/cometbft/cometbft/crypto/ed25519"
	cjson "github.com/cometbft/cometbft/libs/json"
	"github.com/cometbft/cometbft/rpc/core"
	ct "github.com/cometbft/cometbft/rpc/core/types"
	sm "github.com/cometbft/cometbft/state"
	"github.com/cometbft/cometbft/types"
	"github.com/cometbft/cometbft/version"
)

type pinBlocks struct {
	sm.BlockStore
	base, head int64
	meta       map[int64]*types.BlockMeta
}

func (b *pinBlocks) Base() int64                            { return b.base }
func (b *pinBlocks) Height() int64                          { return b.head }
func (b *pinBlocks) LoadBlockMeta(h int64) *types.BlockMeta { return b.meta[h] }
func (b *pinBlocks) LoadBlockCommit(h int64) *types.Commit {
	return &types.Commit{Height: h, BlockID: b.meta[h].BlockID, Signatures: []types.CommitSig{types.NewCommitSigAbsent()}}
}

type pinState struct {
	sm.Store
	s sm.State
}

func (s *pinState) Load() (sm.State, error) { return s.s, nil }

func TestRetainedPinAfterPruning(t *testing.T) {
	p, _ := native.ForChain("osmo-test-5")
	p.Height = 10
	val, _ := types.RandValidatorSet(1, 10)
	bs := &pinBlocks{base: 10, head: 11, meta: map[int64]*types.BlockMeta{}}
	for i := int64(10); i <= 12; i++ {
		h := types.Header{ChainID: p.Chain, Height: i, Time: time.Now().UTC(), ValidatorsHash: val.Hash(), NextValidatorsHash: val.Hash(), ProposerAddress: val.Proposer.Address}
		h.Version.Block = version.BlockProtocol
		bs.meta[i] = &types.BlockMeta{Header: h, BlockID: types.BlockID{Hash: h.Hash(), PartSetHeader: types.PartSetHeader{Total: 1, Hash: bytes.Repeat([]byte{1}, 32)}}}
	}
	p.Hash = bs.meta[10].BlockID.Hash.String()
	state := &pinState{s: sm.State{ChainID: p.Chain, Validators: val, LastBlockHeight: 11, LastBlockID: bs.meta[11].BlockID}}
	key := ed25519.GenPrivKey().PubKey()
	env := &core.Environment{StateStore: state, BlockStore: bs, PubKey: key, GenDoc: &types.GenesisDoc{ChainID: p.Chain, AppState: json.RawMessage(`{"key": "a b"}`)}}
	file := filepath.Join(t.TempDir(), "anchors", "pin.json")
	pin, err := loadPin(file, env, p, true)
	if err != nil {
		t.Fatal(err)
	}
	if err = pin.persist(file, env); err != nil {
		t.Fatal(err)
	}
	delete(bs.meta, 10)
	bs.base = 11
	env.GenDoc.AppState = json.RawMessage(`{"key":"a b"}`)
	pin, err = loadPin(file, env, p, false)
	if err != nil {
		t.Fatal(err)
	}
	bs.head, state.s.LastBlockHeight, state.s.LastBlockID = 12, 12, bs.meta[12].BlockID
	if err = pin.persist(file, env); err != nil {
		t.Fatal(err)
	}
	delete(bs.meta, 11)
	bs.base = 12
	pin, err = loadPin(file, env, p, false)
	if err != nil || pin.WitnessHeight != 12 {
		t.Fatal(pin, err)
	}
	header, err := cjson.Marshal(pin.Signed)
	if err != nil {
		t.Fatal(err)
	}
	handler := nativeHandler(env, p, header)
	get := func(h int64) *httptest.ResponseRecorder {
		body, _ := json.Marshal(native.Request{Height: h})
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("POST", p.Prefix+"header", bytes.NewReader(body)))
		return w
	}
	result := get(10)
	var c ct.ResultCommit
	if result.Code != 200 || cjson.Unmarshal(result.Body.Bytes(), &c) != nil || c.Header.Hash().String() != p.Hash || get(11).Code == 200 {
		t.Fatal("retained header query")
	}
	reject := func(why string) {
		t.Helper()
		if _, err := loadPin(file, env, p, false); err == nil {
			t.Fatal("accepted " + why)
		}
	}
	env.PubKey = ed25519.GenPrivKey().PubKey()
	reject("different reader")
	env.PubKey = key
	env.GenDoc.AppState = json.RawMessage(`{"key":"ab"}`)
	reject("different genesis")
	env.GenDoc.AppState = json.RawMessage(`{"key":"a b"}`)
	original := p.Hash
	p.Hash = bs.meta[12].BlockID.Hash.String()
	reject("different checkpoint")
	p.Hash = original
	bs.meta[12].Header.AppHash = []byte("fork")
	reject("forked witness")
	delete(bs.meta, 12)
	reject("missing witness")
	if err = os.WriteFile(file, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	reject("incomplete receipt")
}
