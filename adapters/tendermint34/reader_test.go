package tendermint34

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/appviews"
	"github.com/PFC-Validator/pledge-streamer/gqlapi"
	abcicli "github.com/tendermint/tendermint/abci/client"
	abci "github.com/tendermint/tendermint/abci/types"
	"github.com/tendermint/tendermint/crypto/ed25519"
	"github.com/tendermint/tendermint/proxy"
	sm "github.com/tendermint/tendermint/state"
	"github.com/tendermint/tendermint/types"
	"google.golang.org/protobuf/encoding/protowire"
)

func fixture() (*reader, *sm.State) {
	hash := bytes.Repeat([]byte{1}, 32)
	plan := &appviews.Plan{ChainID: "fixture-1", Slug: "fork", Every: 1, Queries: []appviews.Request{{Name: "balance", Account: "fixture", Denom: "uatom"}}}
	vs := types.NewValidatorSet([]*types.Validator{types.NewValidator(ed25519.GenPrivKey().PubKey(), 10)})
	state := &sm.State{ChainID: plan.ChainID, LastBlockHeight: 17, LastBlockTime: time.Now(), LastBlockID: types.BlockID{Hash: hash}, AppHash: bytes.Repeat([]byte{2}, 32), Validators: vs}
	return &reader{config: Config{ChainID: plan.ChainID, Slug: plan.Slug, AnchorHeight: 17, AnchorHash: hex.EncodeToString(hash)},
		cache: &appviews.Cache{Plan: plan}, state: func() sm.State { return *state }, syncing: func() bool { return false }, local: ed25519.GenPrivKey().PubKey().Address()}, state
}

func TestVerify(t *testing.T) {
	r, st := fixture()
	if _, err := Start(t.Context(), nil, r.config); err == nil {
		t.Fatal("accepted missing host")
	}
	meta := types.BlockMeta{Header: types.Header{ChainID: st.ChainID, Height: st.LastBlockHeight}, BlockID: st.LastBlockID}
	if err := r.config.verify(&meta, r.cache.Plan); err != nil {
		t.Fatal(err)
	}
	if err := identity(*st, r.config, r.local); err != nil {
		t.Fatal(err)
	}
	if r.config.verify(nil, r.cache.Plan) == nil || r.config.verify(&meta, nil) == nil {
		t.Fatal("missing identity or consumer")
	}
	for _, change := range []func(*Config){
		func(c *Config) { c.AnchorHash = "ff" },
		func(c *Config) { c.AnchorHash = hex.EncodeToString(st.AppHash) },
		func(c *Config) { c.AnchorHeight++ },
		func(c *Config) { c.ChainID = "other" },
		func(c *Config) { c.Slug = "other" },
	} {
		c := r.config
		change(&c)
		if err := c.verify(&meta, r.cache.Plan); err == nil {
			t.Fatal("accepted mismatch", c)
		}
	}
	for _, vs := range []**types.ValidatorSet{&st.LastValidators, &st.NextValidators, &st.Validators} {
		original := *vs
		key := ed25519.GenPrivKey().PubKey()
		*vs = types.NewValidatorSet([]*types.Validator{types.NewValidator(key, 10)})
		if err := identity(*st, r.config, key.Address()); err == nil {
			t.Fatal("voting identity accepted")
		}
		*vs = original
	}
}

type fixtureApp struct {
	abci.BaseApplication
	respond func(abci.RequestQuery) abci.ResponseQuery
}

func (f fixtureApp) Query(req abci.RequestQuery) abci.ResponseQuery { return f.respond(req) }

func TestPinnedABCI(t *testing.T) {
	r, st := fixture()
	var response abci.ResponseQuery
	var calls int
	app := fixtureApp{respond: func(req abci.RequestQuery) abci.ResponseQuery {
		calls++
		if req.Path != "/cosmos.bank.v1beta1.Query/Balance" || req.Height != 17 || string(req.Data) != "\x0a\x07fixture\x12\x05uatom" {
			t.Fatal(req)
		}
		return response
	}}
	r.read = localRead(proxy.NewAppConnQuery(abcicli.NewLocalClient(nil, app)))
	coin := protowire.AppendString([]byte{10}, "uatom")
	coin = protowire.AppendString(append(coin, 18), "9007199254740993")
	response = abci.ResponseQuery{Value: protowire.AppendBytes([]byte{10}, coin), Height: 17}
	r.sample(t.Context())
	schema, err := gqlapi.LocalViews(r.cache)
	if err != nil {
		t.Fatal(err)
	}
	result := schema.Exec(t.Context(), `{contractState(name:"balance"){source height data}}`, "", nil)
	if calls != 1 || len(result.Errors) != 0 || string(result.Data) != `{"contractState":{"source":"embedded","height":17,"data":"{\"amount\":\"9007199254740993\",\"denom\":\"uatom\"}"}}` {
		t.Fatal(calls, string(result.Data), result.Errors)
	}
	for _, invalid := range []abci.ResponseQuery{{Code: 5, Height: 17, Value: response.Value}, {Height: 16, Value: response.Value}, {Height: 17, Value: append(response.Value, response.Value...)}, {Height: 17, Value: []byte{0xff}}, {Height: 17, Value: make([]byte, appviews.MaxResponse+1)}} {
		response = invalid
		if _, err := r.read(t.Context(), appviews.Head{Height: st.LastBlockHeight}, r.cache.Plan.Queries[0]); err == nil {
			t.Fatal("accepted invalid reply")
		}
	}
}

func TestInvalidate(t *testing.T) {
	for _, why := range []string{"stale", "future", "sync", "fork", "voting", "advanced", "unavailable"} {
		t.Run(why, func(t *testing.T) {
			r, st := fixture()
			r.read = func(context.Context, appviews.Head, appviews.Request) (json.RawMessage, error) {
				return json.RawMessage("{}"), nil
			}
			r.sample(t.Context())
			if r.cache.Latest() == nil {
				t.Fatal("no observation")
			}
			st.LastBlockHeight++
			switch why {
			case "stale":
				st.LastBlockTime = time.Now().Add(-2 * time.Minute)
			case "future":
				st.LastBlockTime = time.Now().Add(time.Minute)
			case "fork":
				st.ChainID = "other"
			case "sync":
				r.syncing = func() bool { return true }
			case "voting":
				r.local = st.Validators.Validators[0].Address
			case "advanced":
				r.read = func(context.Context, appviews.Head, appviews.Request) (json.RawMessage, error) {
					st.LastBlockHeight++
					return json.RawMessage("{}"), nil
				}
			case "unavailable":
				r.read = func(context.Context, appviews.Head, appviews.Request) (json.RawMessage, error) {
					return nil, fmt.Errorf("not available")
				}
			}
			r.sample(t.Context())
			if r.cache.Latest() != nil {
				t.Fatal("old sample retained")
			}
		})
	}
}

func TestEventDriven(t *testing.T) {
	r, st := fixture()
	var height atomic.Int64
	height.Store(17)
	r.state = func() sm.State { s := *st; s.LastBlockHeight = height.Load(); return s }
	r.cache = nil
	got := make(chan int64, 4)
	r.config.OnCommit = func(h appviews.Head) { got <- h.Height }
	bus := types.NewEventBus()
	if err := bus.Start(); err != nil {
		t.Fatal(err)
	}
	defer bus.Stop()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); r.watch(ctx, bus, bus.Quit()) }()
	defer cancel()
	expect := func(want int64) {
		t.Helper()
		select {
		case h := <-got:
			if h != want {
				t.Fatalf("got %d, want %d", h, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("missing new head")
		}
	}
	expect(17)
	height.Store(18)
	if err := bus.PublishEventNewBlock(types.EventDataNewBlock{}); err != nil {
		t.Fatal(err)
	}
	expect(18)
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown stalled")
	}
}
