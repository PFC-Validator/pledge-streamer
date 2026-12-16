package tendermint34

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	shared "github.com/PFC-Validator/pledge-streamer/votes"
	"github.com/tendermint/tendermint/mempool"
	"github.com/tendermint/tendermint/p2p"
	sm "github.com/tendermint/tendermint/state"
	"github.com/tendermint/tendermint/types"
)

type relay struct {
	p2p.Peer
	network string
}

func (relay) ID() p2p.ID           { return "first" }
func (relay) IsRunning() bool      { return true }
func (p relay) Get(key string) any { return p }
func (relay) GetHeight() int64     { return 99 }
func (p relay) NodeInfo() p2p.NodeInfo {
	return p2p.DefaultNodeInfo{DefaultNodeID: p.ID(), Network: p.network, Channels: []byte{mempool.MempoolChannel}}
}
func TestVoteSources(t *testing.T) {
	v := &types.Vote{ValidatorAddress: bytes.Repeat([]byte{1}, 20), Height: 100, Round: 1, Type: 1}
	network := "test"
	m := &voteMonitor{chain: "test", slug: "test-fork", peer: func(id p2p.ID) p2p.Peer { return relay{network: network} }}
	vs := &types.ValidatorSet{Validators: []*types.Validator{{Address: v.ValidatorAddress}}}
	s := sm.State{ChainID: "test", LastBlockHeight: 99, Validators: vs}
	read := func() shared.Row[p2p.ID] {
		w := httptest.NewRecorder()
		m.serve(w, httptest.NewRequest("GET", "/vote_sources", nil))
		var result struct {
			Chain, Slug, Mode string
			Validators        []shared.Row[p2p.ID]
		}
		if json.Unmarshal(w.Body.Bytes(), &result) != nil || result.Mode != "embedded" || result.Chain != "test" || result.Slug != "test-fork" || len(result.Validators) != 1 {
			t.Fatal(w.Body.String())
		}
		return result.Validators[0]
	}
	m.refresh(s, true)
	m.observe(v, "sync", time.Now())
	m.refresh(s, false)
	m.observe(v, "", time.Now())
	if read().Last != nil {
		t.Fatal("attributed syncing or local vote")
	}
	m.observe(v, "first", time.Now())
	m.observe(v, "duplicate", time.Now())
	row := read()
	if !row.Eligible || !row.Fresh || row.Last.Peer != "first" || row.Last.Phase != "prevote" {
		t.Fatal(row)
	}
	network = "different"
	if read().Eligible {
		t.Fatal("wrong chain")
	}
	v.Type = 2
	m.observe(v, "second", time.Now())
	s.LastBlockHeight++
	m.refresh(s, false)
	if v := read().Last; v.Peer != "second" || v.Phase != "precommit" {
		t.Fatal(v)
	}
	s.ChainID = "other"
	m.refresh(s, false)
	w := httptest.NewRecorder()
	m.serve(w, nil)
	if w.Code != 503 {
		t.Fatal("wrong chain served")
	}
}
