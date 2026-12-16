// Package tendermint34 connects a non-voting Tendermint node to the Streamer
// application views and committed head callback, without any RPC client.
package tendermint34

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/PFC-Validator/pledge-streamer/appviews"
	"github.com/PFC-Validator/pledge-streamer/gqlapi"
	abci "github.com/tendermint/tendermint/abci/types"
	"github.com/tendermint/tendermint/crypto"
	"github.com/tendermint/tendermint/node"
	"github.com/tendermint/tendermint/proxy"
	sm "github.com/tendermint/tendermint/state"
	"github.com/tendermint/tendermint/types"
)

type Config struct {
	ChainID, Slug string
	AnchorHeight  int64
	AnchorHash    string // hex block ID, not the application root
	// OnCommit receives the current head on startup and subsequent fresh
	// heads. The callback runs serially outside consensus and must return
	// promptly. Heads may be coalesced. It is not a durable archive feed.
	OnCommit func(appviews.Head)
	// VoteSources requires the acceptance hook in vote-hook.patch.
	VoteSources bool
}

func (c Config) verify(meta *types.BlockMeta, plan *appviews.Plan) error {
	hash, err := hex.DecodeString(c.AnchorHash)
	if err != nil || len(hash) != 32 || bytes.Equal(hash, make([]byte, 32)) || c.AnchorHeight < 1 || c.ChainID == "" || c.Slug == "" || meta == nil || meta.Header.ChainID != c.ChainID || meta.Header.Height != c.AnchorHeight || !bytes.Equal(meta.BlockID.Hash, hash) {
		return errors.New("missing or mismatched retained reader anchor")
	}
	if plan != nil && (plan.ChainID != c.ChainID || plan.Slug != c.Slug) {
		return errors.New("state view host mismatch")
	}
	if plan == nil && c.OnCommit == nil && !c.VoteSources {
		return errors.New("reader requires application views, committed heads or vote sources")
	}
	return nil
}

func identity(st sm.State, c Config, local []byte) error {
	if len(local) != crypto.AddressSize || st.ChainID != c.ChainID || st.LastBlockHeight < c.AnchorHeight || st.Validators == nil || st.Validators.Size() == 0 {
		return errors.New("invalid local reader identity")
	}
	if st.LastBlockHeight == c.AnchorHeight && !strings.EqualFold(st.LastBlockID.Hash.String(), c.AnchorHash) {
		return errors.New("reader anchor does not match committed state")
	}
	for _, vs := range []*types.ValidatorSet{st.Validators, st.NextValidators, st.LastValidators} {
		if vs != nil && vs.HasAddress(local) {
			return errors.New("reader cannot run on a voting node")
		}
	}
	return nil
}

// Start attaches after Node.Start and returns an idempotent shutdown function.
// Stop before closing the node. State views and vote sources are independently optional.
func Start(ctx context.Context, n *node.Node, c Config) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if n == nil || !n.IsRunning() || n.EventBus() == nil || n.ConsensusState() == nil || n.ConsensusReactor() == nil || n.BlockStore() == nil || n.PrivValidator() == nil || n.ProxyApp() == nil || n.ProxyApp().Query() == nil {
		return nil, errors.New("reader needs a running Tendermint node")
	}
	plan, err := appviews.Load(os.Getenv("PLEDGE_STATE_VIEWS"))
	if err != nil {
		return nil, err
	}
	if err = c.verify(n.BlockStore().LoadBlockMeta(c.AnchorHeight), plan); err != nil {
		return nil, err
	}
	key, err := n.PrivValidator().GetPubKey()
	if err != nil || key == nil {
		return nil, errors.New("missing node public key")
	}
	address := key.Address()
	if err = identity(n.ConsensusState().GetState(), c, address); err != nil {
		return nil, err
	}
	r := &reader{config: c, local: address, read: localRead(n.ProxyApp().Query()), state: n.ConsensusState().GetState, syncing: n.ConsensusReactor().WaitSync}
	run, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	closeServer := func() {}
	if plan != nil {
		r.cache = &appviews.Cache{Plan: plan}
		closeServer, err = gqlapi.StartLocalViews(run, r.cache)
		if err != nil {
			cancel()
			return nil, err
		}
	}
	closeVotes := func() {}
	if c.VoteSources {
		r.votes, closeVotes, err = startVotes(n, c.ChainID, c.Slug)
		if err != nil {
			cancel()
			closeServer()
			return nil, err
		}
	}
	wg.Go(func() {
		defer closeServer()
		defer closeVotes()
		r.watch(run, n.EventBus(), n.Quit())
	})
	return sync.OnceFunc(func() { cancel(); wg.Wait() }), nil
}

type reader struct {
	config            Config
	local             []byte
	state             func() sm.State
	syncing           func() bool
	read              appviews.Read
	votes             *voteMonitor
	cache             *appviews.Cache
	observed, emitted int64
}

func localRead(app proxy.AppConnQuery) appviews.Read {
	return appviews.SDKRead(func(ctx context.Context, height int64, path string, data []byte) ([]byte, int64, error) {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		res, err := app.QuerySync(abci.RequestQuery{Height: height, Path: path, Data: data})
		if err != nil || res == nil || res.Code != 0 {
			return nil, 0, errors.New("application query unavailable")
		}
		return res.Value, res.Height, nil
	})
}

func (r *reader) head() (appviews.Head, bool) {
	if r.syncing() {
		return appviews.Head{}, false
	}
	st := r.state()
	age := time.Since(st.LastBlockTime)
	if identity(st, r.config, r.local) != nil || age > 90*time.Second || age < -10*time.Second || len(st.LastBlockID.Hash) != 32 || len(st.AppHash) != 32 {
		return appviews.Head{}, false
	}
	return appviews.Head{Height: st.LastBlockHeight, Time: st.LastBlockTime, Hash: bytes.Clone(st.LastBlockID.Hash), AppHash: bytes.Clone(st.AppHash)}, true
}

func (r *reader) sample(ctx context.Context) {
	if r.votes != nil {
		r.votes.refresh(r.state(), r.syncing())
	}
	h, ok := r.head()
	if !ok || h.Height < r.observed || h.Height < r.emitted {
		if r.cache != nil {
			r.cache.Clear()
		}
		r.observed = 0
		return
	}
	if r.config.OnCommit != nil && h.Height > r.emitted {
		r.emitted = h.Height
		event := h
		event.Hash = bytes.Clone(h.Hash)
		event.AppHash = bytes.Clone(h.AppHash)
		r.config.OnCommit(event)
	}
	if r.cache == nil || r.observed != 0 && h.Height-r.observed < r.cache.Plan.Every {
		return
	}
	r.observed = h.Height
	run, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	_, err := r.cache.Observe(run, h, r.read, func() bool {
		tip, ok := r.head()
		return ok && tip.Height == h.Height && bytes.Equal(tip.Hash, h.Hash) && bytes.Equal(tip.AppHash, h.AppHash)
	})
	if err != nil {
		r.cache.Clear()
		log.Printf("view gap at %d: %v", h.Height, err)
	}
}

func (r *reader) watch(ctx context.Context, bus *types.EventBus, quit <-chan struct{}) {
	const id = "streamer-application-views"
	var sub types.Subscription
	defer func() {
		if sub != nil {
			stop, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_ = bus.UnsubscribeAll(stop, id)
		}
	}()
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for ctx.Err() == nil {
		if sub == nil {
			sub, _ = bus.Subscribe(ctx, id, types.EventQueryNewBlock, 16)
		}
		r.sample(ctx)
		if sub == nil {
			select {
			case <-ctx.Done():
				return
			case <-quit:
				return
			case <-tick.C:
			}
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-quit:
			return
		case <-tick.C:
		case _, ok := <-sub.Out():
			if !ok {
				sub = nil
			}
		case <-sub.Cancelled():
			sub = nil
		}
	}
}
