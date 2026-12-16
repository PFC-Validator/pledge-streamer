package tendermint34

import (
	"bytes"
	"errors"
	"net/http"
	"sync/atomic"
	"time"

	shared "github.com/PFC-Validator/pledge-streamer/votes"
	"github.com/tendermint/tendermint/mempool"
	"github.com/tendermint/tendermint/node"
	"github.com/tendermint/tendermint/p2p"
	sm "github.com/tendermint/tendermint/state"
	"github.com/tendermint/tendermint/types"
)

type observer interface {
	SetVoteObserver(func(*types.Vote, p2p.ID, time.Time))
}

type voteTip struct {
	height  int64
	next    string
	syncing bool
	index   shared.Index[p2p.ID]
}
type voteMonitor struct {
	chain, slug string
	book        shared.Book[p2p.ID]
	tip         atomic.Pointer[voteTip]
	peer        func(p2p.ID) p2p.Peer
}

func startVotes(n *node.Node, chain, slug string) (*voteMonitor, func(), error) {
	src, ok := any(n.ConsensusState()).(observer)
	if !ok || n.Switch() == nil {
		return nil, nil, errors.New("vote sources require an instrumented Tendermint host")
	}
	m := &voteMonitor{chain: chain, slug: slug, peer: n.Switch().Peers().Get}
	m.refresh(n.ConsensusState().GetState(), n.ConsensusReactor().WaitSync())
	if m.tip.Load() == nil {
		return nil, nil, errors.New("invalid initial vote source state")
	}
	closeServer, err := shared.Listen(m.serve)
	if err != nil {
		return nil, nil, err
	}
	src.SetVoteObserver(m.observe)
	return m, func() { src.SetVoteObserver(nil); closeServer() }, nil
}

func (m *voteMonitor) refresh(s sm.State, syncing bool) {
	if s.ChainID != m.chain || s.Validators == nil || s.Validators.Size() == 0 {
		m.tip.Store(nil)
		return
	}
	if tip := m.tip.Load(); tip == nil || tip.height != s.LastBlockHeight {
		keys := make([]string, 0, s.Validators.Size())
		for _, v := range s.Validators.Validators {
			keys = append(keys, v.Address.String())
		}
		m.book.Refresh(keys)
	}
	m.tip.Store(&voteTip{s.LastBlockHeight, s.Validators.GetProposer().Address.String(), syncing, m.book.Index()})
}

func (m *voteMonitor) observe(v *types.Vote, id p2p.ID, seen time.Time) {
	if v == nil {
		return
	}
	tip := m.tip.Load()
	if tip == nil || tip.syncing {
		return
	}
	m.book.Observe(v.ValidatorAddress.String(), v.Height, v.Round, int32(v.Type), id, seen)
}
func (m *voteMonitor) serve(w http.ResponseWriter, r *http.Request) {
	tip := m.tip.Load()
	if tip == nil {
		http.Error(w, "vote sources unavailable", 503)
		return
	}
	tip.index.Write(w, m.chain, m.slug, tip.height, tip.next, tip.syncing, nil, nil, func(id p2p.ID) bool {
		p := m.peer(id)
		if p == nil || p.ID() != id || !p.IsRunning() {
			return false
		}
		info, ok := p.NodeInfo().(p2p.DefaultNodeInfo)
		if !ok || info.ID() != id || info.Network != m.chain || !bytes.Contains(info.Channels, []byte{mempool.MempoolChannel}) {
			return false
		}
		state, ok := p.Get(types.PeerStateKey).(interface{ GetHeight() int64 })
		return ok && state.GetHeight() >= tip.height
	})
}
