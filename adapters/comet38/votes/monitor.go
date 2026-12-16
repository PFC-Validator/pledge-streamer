package votes

import (
	"bytes"
	"context"
	"errors"

	shared "github.com/PFC-Validator/pledge-streamer/votes"
	"net/http"

	"sync"
	"sync/atomic"
	"time"

	"github.com/cometbft/cometbft/mempool"
	"github.com/cometbft/cometbft/p2p"
	rpc "github.com/cometbft/cometbft/rpc/core"
	"github.com/cometbft/cometbft/types"
)

type Row = shared.Row[p2p.ID]

type head struct {
	height  int64
	next    string
	syncing bool
}
type Monitor struct {
	Book
	mu          sync.RWMutex
	tip         head
	names       atomic.Pointer[Names]
	env         *rpc.Environment
	chain, slug string
	close       func()
}

func (m *Monitor) Close() { m.close() }

// Start attaches one observer after the host has checked the chain and fork.
// Only the local sidecar can reach this listener. No queries run in consensus.
func Start(ctx context.Context, env *rpc.Environment, chain, slug string) (*Monitor, error) {
	if env == nil || env.StateStore == nil || env.ConsensusReactor == nil || env.P2PPeers == nil || chain == "" || slug == "" {
		return nil, errors.New("incomplete reader for vote monitoring")
	}
	src, ok := env.ConsensusState.(Observer)
	if !ok {
		return nil, errors.New("reader build lacks the consensus vote observer")
	}
	m := &Monitor{env: env, chain: chain, slug: slug}
	if err := m.refresh(); err != nil {
		return nil, err
	}
	closeServer, err := shared.Listen(m.Handler(nil))
	if err != nil {
		return nil, err
	}
	run, cancel := context.WithCancel(ctx)
	src.SetVoteObserver(m.Observe)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); m.watch(run) }()
	go func() { defer wg.Done(); m.directory(run) }()
	m.close = sync.OnceFunc(func() { src.SetVoteObserver(nil); cancel(); closeServer(); wg.Wait() })
	return m, nil
}

func (m *Monitor) refresh() error {
	s, err := m.env.StateStore.Load()
	if err != nil {
		return err
	}
	if s.ChainID != m.chain || s.Validators == nil || s.Validators.Size() == 0 {
		return errors.New("vote monitor chain or validator set mismatch")
	}
	next := head{height: s.LastBlockHeight, next: s.Validators.GetProposer().Address.String(), syncing: m.env.ConsensusReactor.WaitSync()}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.tip.height != next.height || !m.Initialized() {
		m.Refresh(s.Validators)
	}
	m.tip = next
	return nil
}

// Follow local block events. Recover from a dropped subscription or a late
// state-store write on the next tick, without ever blocking vote ingestion.
func (m *Monitor) watch(ctx context.Context) {
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	const id = "streamer-vote-monitor"
	var sub types.Subscription
	defer func() {
		if sub != nil {
			_ = m.env.EventBus.UnsubscribeAll(context.Background(), id)
		}
	}()
	for {
		if sub == nil && m.env.EventBus != nil {
			sub, _ = m.env.EventBus.Subscribe(ctx, id, types.EventQueryNewBlock, 16)
		}
		if sub == nil {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		} else {
			select {
			case <-ctx.Done():
				return
			case <-sub.Out():
			case <-tick.C:
			case <-sub.Canceled():
				sub = nil
			}
		}
		if err := m.refresh(); err != nil {
			m.mu.Lock()
			m.tip.syncing = true
			m.mu.Unlock()
		}
	}
}

func (m *Monitor) directory(ctx context.Context) {
	if m.env.ProxyAppQuery == nil {
		return
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	var loaded int64
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		m.mu.RLock()
		tip := m.tip
		m.mu.RUnlock()
		delay := 10 * time.Second
		if !tip.syncing && tip.height > 0 && (loaded == 0 || tip.height-loaded >= 50) {
			run, cancel := context.WithTimeout(ctx, 2*time.Second)
			names, err := ReadNames(run, m.env.ProxyAppQuery, tip.height)
			cancel()
			if err == nil && len(names) > 0 {
				m.names.Store(&names)
				loaded = tip.height
			}
		}
		timer.Reset(delay)
	}
}

func Connected(peer p2p.Peer, id p2p.ID, chain string, height int64) bool {
	if peer == nil || peer.ID() != id || !peer.IsRunning() {
		return false
	}
	info, ok := peer.NodeInfo().(p2p.DefaultNodeInfo)
	if !ok || info.ID() != id || info.Network != chain || !bytes.Contains(info.Channels, []byte{mempool.MempoolChannel}) {
		return false
	}
	state, ok := peer.Get(types.PeerStateKey).(mempool.PeerState)
	return ok && state.GetHeight() >= height
}

func (m *Monitor) Handler(pinned func(string) bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		m.mu.RLock()
		tip, index := m.tip, m.Index()
		m.mu.RUnlock()
		var names Names
		if n := m.names.Load(); n != nil {
			names = *n
		}
		peers := m.env.P2PPeers.Peers()
		index.Write(w, m.chain, m.slug, tip.height, tip.next, tip.syncing, names, pinned, func(id p2p.ID) bool { return Connected(peers.Get(id), id, m.chain, tip.height) })
	}
}
