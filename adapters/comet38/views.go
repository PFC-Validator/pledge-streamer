package comet38

import (
	"bytes"
	"context"
	"errors"
	"log"
	"os"
	"sync"
	"time"

	"github.com/PFC-Validator/pledge-streamer/appviews"
	"github.com/PFC-Validator/pledge-streamer/archive"
	"github.com/PFC-Validator/pledge-streamer/gqlapi"
	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/cometbft/cometbft/proxy"
	"github.com/cometbft/cometbft/rpc/core"
	"github.com/cometbft/cometbft/types"
)

func localView(app proxy.AppConnQuery) appviews.Read {
	return appviews.SDKRead(func(ctx context.Context, height int64, path string, data []byte) ([]byte, int64, error) {
		result, err := app.Query(ctx, &abci.RequestQuery{Path: path, Height: height, Data: data})
		if err != nil || result == nil || result.Code != 0 {
			return nil, 0, errors.New("application query unavailable")
		}
		return result.Value, result.Height, nil
	})
}

// StartViews runs after host identity checks. The optional listener is local
// to the pod, including on hosts without a database or full GraphQL service.
func StartViews(ctx context.Context, env *core.Environment, chain, slug string, a *archive.Archive) (func(), error) {
	plan, err := appviews.Load(os.Getenv("PLEDGE_STATE_VIEWS"))
	if err != nil {
		return nil, err
	}
	if plan == nil {
		return func() {}, nil
	}
	if plan.Slug != slug || plan.ChainID != chain || env == nil || env.ProxyAppQuery == nil || env.EventBus == nil || env.StateStore == nil || env.ConsensusReactor == nil {
		return nil, errors.New("state view host mismatch")
	}
	if a != nil && (a.Lane().Slug != slug || a.Lane().ChainID != chain) {
		return nil, errors.New("state view archive mismatch")
	}
	cache := &appviews.Cache{Plan: plan}
	run, cancel := context.WithCancel(ctx)
	closeServer, err := gqlapi.StartLocalViews(run, cache)
	if err != nil {
		cancel()
		return nil, err
	}
	var wg sync.WaitGroup
	queue := make(chan *appviews.Sample, 4)
	if a != nil {
		wg.Go(func() { saveViews(run, a, plan, queue) })
	}
	wg.Go(func() { watchViews(run, env, cache, queue, a != nil) })
	return sync.OnceFunc(func() { cancel(); closeServer(); wg.Wait() }), nil
}

func watchViews(ctx context.Context, env *core.Environment, cache *appviews.Cache, queue chan<- *appviews.Sample, save bool) {
	const id = "streamer-application-views"
	var sub types.Subscription
	defer func() {
		if sub != nil {
			_ = env.EventBus.UnsubscribeAll(context.Background(), id)
		}
	}()
	retry := time.NewTicker(5 * time.Second)
	defer retry.Stop()
	read := localView(env.ProxyAppQuery)
	var last int64
	for ctx.Err() == nil {
		if sub == nil {
			sub, _ = env.EventBus.Subscribe(ctx, id, types.EventQueryNewBlock, 16)
		}
		st, err := env.StateStore.Load()
		if err != nil || st.ChainID != cache.Plan.ChainID || st.LastBlockHeight < 1 || env.ConsensusReactor.WaitSync() || st.LastBlockHeight < last {
			cache.Clear()
			last = 0
		} else if last == 0 || st.LastBlockHeight-last >= cache.Plan.Every {
			h := appviews.Head{Height: st.LastBlockHeight, Hash: st.LastBlockID.Hash, AppHash: st.AppHash, Time: st.LastBlockTime}
			last = h.Height
			run, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
			sample, err := cache.Observe(run, h, read, func() bool {
				tip, err := env.StateStore.Load()
				return err == nil && tip.ChainID == st.ChainID && !env.ConsensusReactor.WaitSync() && tip.LastBlockHeight == h.Height && tip.LastBlockID.Equals(st.LastBlockID) && bytes.Equal(tip.AppHash, h.AppHash)
			})
			cancel()
			if err != nil {
				cache.Clear()
				log.Printf("view gap at %d: %v", h.Height, err)
			} else if save {
				select {
				case queue <- sample:
				default:
					log.Printf("view gap at %d: archive backlog", h.Height)
				}
			}
		}
		if sub == nil {
			select {
			case <-ctx.Done():
				return
			case <-retry.C:
			}
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-retry.C:
		case _, ok := <-sub.Out():
			if !ok {
				sub = nil
			}
		case <-sub.Canceled():
			sub = nil
		}
	}
}

func saveViews(ctx context.Context, a *archive.Archive, p *appviews.Plan, queue <-chan *appviews.Sample) {
	for {
		select {
		case <-ctx.Done():
			return
		case sample := <-queue:
			pending, stop := context.WithTimeout(ctx, 45*time.Second)
			var err error
			for pending.Err() == nil {
				err = p.Persist(pending, a, sample)
				if err == nil {
					break
				}
				select {
				case <-pending.Done():
				case <-time.After(time.Second):
				}
			}
			stop()
			if err != nil {
				log.Printf("view gap at %d: %v", sample.Height, err)
			}
		}
	}
}
