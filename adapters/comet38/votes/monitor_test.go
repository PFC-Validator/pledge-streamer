package votes

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/cometbft/cometbft/mempool"
	"github.com/cometbft/cometbft/p2p"
	rpc "github.com/cometbft/cometbft/rpc/core"
	"github.com/cometbft/cometbft/types"
)

type peer struct {
	p2p.Peer
	chain string
}

func (p peer) ID() p2p.ID { return "a" }
func (p peer) NodeInfo() p2p.NodeInfo {
	return p2p.DefaultNodeInfo{DefaultNodeID: p.ID(), Network: p.chain, Channels: []byte{mempool.MempoolChannel}}
}
func (p peer) IsRunning() bool  { return true }
func (p peer) Get(string) any   { return p }
func (p peer) GetHeight() int64 { return 25 }

type peers struct {
	p2p.IPeerSet
	p peer
}

func (p peers) Get(id p2p.ID) p2p.Peer { return p.p }

type sw struct {
	*p2p.Switch
	ps peers
}

func (s sw) Peers() p2p.IPeerSet { return s.ps }

func TestMonitor(t *testing.T) {
	for _, chain := range []string{"alpha", "beta"} {
		v := &types.Vote{ValidatorAddress: bytes.Repeat([]byte{1}, 20), Height: 25, Type: 1}
		addr := v.ValidatorAddress.String()
		set := &types.ValidatorSet{Validators: []*types.Validator{{Address: v.ValidatorAddress}, {Address: bytes.Repeat([]byte{2}, 20)}}}
		m := &Monitor{env: &rpc.Environment{P2PPeers: sw{ps: peers{p: peer{chain: "alpha"}}}}, chain: chain, slug: "fork-b", tip: head{height: 25, next: addr}}
		m.Refresh(set)
		now := time.Now()
		m.Observe(v, "", now)
		if m.Relay(addr, 25, now) != "" {
			t.Fatal("local vote")
		}
		m.Observe(v, "a", now)
		m.Observe(v, "b", now)
		if m.Relay(addr, 25, now) != "a" || m.Relay(addr, 25, now.Add(15*time.Second)) != "" {
			t.Fatal("age or duplicate")
		}
		v.Type = 2
		m.Observe(v, "a", now)
		m.Refresh(set)
		m.names.Store(&Names{addr: {Moniker: "test"}})
		for _, syncing := range []bool{false, true} {
			m.tip.syncing = syncing
			w := httptest.NewRecorder()
			m.Handler(func(key string) bool { return key == addr })(w, httptest.NewRequest("GET", "/vote_sources", nil))
			var result struct {
				Chain, Slug, Mode string
				Validators        []Row
			}
			if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || result.Chain != chain || result.Slug != "fork-b" || result.Mode != "embedded" || len(result.Validators) != 2 {
				t.Fatal(err, w.Body.String())
			}
			r := result.Validators[0]
			if !r.Pinned || !r.Fresh || r.Last == nil || r.Last.Phase != "precommit" || r.Moniker != "test" || r.Eligible != (chain == "alpha" && !syncing) || result.Validators[1].Last != nil {
				t.Fatal(w.Body.String())
			}
		}
		set.Validators = set.Validators[1:]
		m.Refresh(set)
		if m.Relay(addr, 25, now) != "" {
			t.Fatal("removed validator")
		}
	}
}
