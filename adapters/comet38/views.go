package comet38

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/PFC-Validator/pledge-streamer/appviews"
	"github.com/PFC-Validator/pledge-streamer/archive"
	"github.com/PFC-Validator/pledge-streamer/gqlapi"
	"github.com/PFC-Validator/pledge-streamer/internal/tokenmeta"
	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/cometbft/cometbft/proxy"
	"github.com/cometbft/cometbft/rpc/core"
	"github.com/cometbft/cometbft/types"
	"google.golang.org/protobuf/encoding/protowire"
)

func localView(app proxy.AppConnQuery) appviews.Read {
	return func(ctx context.Context, h appviews.Head, q appviews.Request) (json.RawMessage, error) {
		query := func(path string, data []byte) ([]byte, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			r, err := app.Query(ctx, &abci.RequestQuery{Path: path, Height: h.Height, Data: data})
			if err != nil || r == nil || r.Code != 0 || r.Height != h.Height || len(r.Value) > appviews.MaxResponse {
				return nil, errors.New("pinned application query unavailable")
			}
			f, ok := fieldsOne(r.Value, 1)
			if !ok || len(f) != 1 {
				return nil, errors.New("invalid application reply")
			}
			return f[0], nil
		}
		if q.Account != "" {
			data := protowire.AppendString([]byte{10}, q.Account)
			data = protowire.AppendString(append(data, 18), q.Denom)
			raw, err := query("/cosmos.bank.v1beta1.Query/Balance", data)
			if err != nil {
				return nil, err
			}
			var denom, amount string
			err = walkFields(raw, func(n protowire.Number, v []byte) error {
				switch n {
				case 1:
					denom = string(v)
				case 2:
					amount = string(v)
				}
				return nil
			})
			if err != nil || denom != q.Denom || amount == "" || len(amount) > 128 || strings.Trim(amount, "0123456789") != "" {
				return nil, errors.New("invalid bank balance")
			}
			return json.Marshal(map[string]string{"denom": denom, "amount": amount})
		}
		smart := func(ctx context.Context, addr, msg string, out any) error {
			data := protowire.AppendString([]byte{10}, addr)
			data = protowire.AppendString(append(data, 18), msg)
			raw, err := query("/cosmwasm.wasm.v1.Query/SmartContractState", data)
			if err != nil {
				return err
			}
			if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
				return errors.New("missing smart result")
			}
			return json.Unmarshal(raw, out)
		}
		if len(q.Msg) != 0 {
			var raw json.RawMessage
			err := smart(ctx, q.Contract, string(q.Msg), &raw)
			return raw, err
		}
		var b tokenmeta.Bank
		if q.Denom != "" {
			raw, err := query("/cosmos.bank.v1beta1.Query/DenomMetadata", protowire.AppendString([]byte{10}, q.Denom))
			if err != nil {
				return nil, err
			}
			b, err = bankMetadata(raw)
			if err != nil {
				return nil, err
			}
		}
		entry, err := tokenmeta.Resolve(ctx, q.Token(), q.Symbol, q.Contract, b, smart)
		if err != nil {
			return nil, err
		}
		if !entry.Valid() {
			return nil, errors.New("invalid token metadata")
		}
		return json.Marshal(entry)
	}
}

// Decode only the stable bank Metadata and DenomUnit fields. This adapter
// must not import any particular Cosmos SDK or wasmd distribution.
func bankMetadata(data []byte) (tokenmeta.Bank, error) {
	var b tokenmeta.Bank
	err := walkFields(data, func(n protowire.Number, v []byte) error {
		switch n {
		case 2:
			var unit tokenmeta.Unit
			var exponent int32
			unit.Exponent = &exponent // proto3 omits an explicitly zero integer
			err := walkFields(v, func(k protowire.Number, x []byte) error {
				switch k {
				case 1:
					unit.Denom = string(x)
				case 2:
					e, l := protowire.ConsumeVarint(x)
					if l < 0 || e > 255 {
						return errors.New("invalid bank exponent")
					}
					exponent = int32(e)
				}
				return nil
			})
			if err != nil {
				return err
			}
			b.Units = append(b.Units, unit)
		case 3:
			b.Base = string(v)
		case 4:
			b.Display = string(v)
		case 5:
			b.Name = string(v)
		case 6:
			b.Symbol = string(v)
		}
		return nil
	})
	return b, err
}
func walkFields(data []byte, fn func(protowire.Number, []byte) error) error {
	for len(data) > 0 {
		n, t, l := protowire.ConsumeTag(data)
		if l < 0 {
			return protowire.ParseError(l)
		}
		data = data[l:]
		var v []byte
		switch t {
		case protowire.BytesType:
			v, l = protowire.ConsumeBytes(data)
		case protowire.VarintType:
			_, l = protowire.ConsumeVarint(data)
			if l > 0 {
				v = data[:l]
			}
		default:
			return errors.New("unexpected bank field type")
		}
		if l < 0 {
			return protowire.ParseError(l)
		}
		if err := fn(n, v); err != nil {
			return err
		}
		data = data[l:]
	}
	return nil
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
	schema, err := gqlapi.LocalViews(cache)
	if err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:8803")
	if err != nil {
		return nil, err
	}
	run, cancel := context.WithCancel(ctx)
	mux := http.NewServeMux()
	mux.Handle("POST /graphql", gqlapi.Transport(run, schema))
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 12 * time.Second, IdleTimeout: 20 * time.Second, MaxHeaderBytes: 8192}
	var wg sync.WaitGroup
	wg.Go(func() {
		if e := srv.Serve(ln); e != nil && !errors.Is(e, http.ErrServerClosed) {
			log.Printf("state views: %v", e)
		}
	})
	queue := make(chan *appviews.Sample, 4)
	if a != nil {
		wg.Go(func() { saveViews(run, a, plan, queue) })
	}
	wg.Go(func() { watchViews(run, env, cache, queue, a != nil) })
	return sync.OnceFunc(func() { cancel(); srv.Close(); wg.Wait() }), nil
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
