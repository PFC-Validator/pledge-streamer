// Package comet38 binds a reader to a running CometBFT 0.38 node.
// The chain application owns its node lifecycle, identity and SDK version.
package comet38

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/PFC-Validator/pledge-streamer/archivefeed"
	"github.com/PFC-Validator/pledge-streamer/reader"
	"github.com/PFC-Validator/pledge-streamer/signals"
	abci "github.com/cometbft/cometbft/abci/types"
	cmtjson "github.com/cometbft/cometbft/libs/json"
	core "github.com/cometbft/cometbft/rpc/core"
	rpctypes "github.com/cometbft/cometbft/rpc/core/types"
	cstate "github.com/cometbft/cometbft/state"
	"github.com/cometbft/cometbft/types"
)

// Local exposes only operator-defined ABCI query paths. The host may supply
// its own LocalRead for chain-specific JSON smart-contract queries.
func Local(env *core.Environment) signals.LocalRead {
	return func(ctx context.Context, h int64, hash string, q signals.LocalQuery) (json.RawMessage, error) {
		state, err := env.StateStore.Load()
		if err != nil || env.ConsensusReactor.WaitSync() || state.LastBlockHeight != h || !strings.EqualFold(hash, state.LastBlockID.Hash.String()) || q.Path == "" || q.Contract != "" {
			return nil, errors.New("local ABCI query requires the current committed height and a module query path")
		}
		res, err := env.ProxyAppQuery.Query(ctx, &abci.RequestQuery{Height: h, Path: q.Path, Data: q.Data})
		if err != nil || res == nil || res.Code != 0 || res.Height != h || len(res.Value) > 48<<10 {
			return nil, errors.New("ABCI query unavailable")
		}
		return json.Marshal(map[string][]byte{"protobuf": res.Value})
	}
}

// Admission is a callback for a host that exposes successful CheckTx events.
// Stock CometBFT does not publish all mempool admissions on the event bus.
func Admission(r *reader.Reader) func(int64, types.Tx) {
	return func(h int64, tx types.Tx) { r.Admit(h, tx) }
}

// Run reads retained pairs from the checkpoint, then uses post-commit events
// as wakeups. A polling fallback covers missed notifications. A missing
// retained response is a gap and must never become an empty result.
func Run(ctx context.Context, r *reader.Reader, env *core.Environment) error {
	if env == nil || env.EventBus == nil || env.BlockStore == nil || env.StateStore == nil || env.ConsensusReactor == nil {
		return errors.New("incomplete local Comet environment")
	}
	const id = "pledge-streamer"
	sub, err := env.EventBus.Subscribe(ctx, id, types.EventQueryNewBlock, 32)
	if err != nil {
		return err
	}
	defer env.EventBus.UnsubscribeAll(context.Background(), id)
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	head := r.Head()
	next := max(head.Tip+1, head.Lane.AnchorHeight)
	for ctx.Err() == nil {
		state, err := env.StateStore.Load()
		if err != nil {
			return err
		}
		if state.ChainID != head.Lane.ChainID {
			return errors.New("unexpected consensus chain")
		}
		if next <= state.LastBlockHeight {
			pair, stamp, err := ReadPair(env, state, next)
			if err != nil {
				return err
			}
			live := !env.ConsensusReactor.WaitSync() && next == state.LastBlockHeight && time.Since(stamp) < time.Minute && time.Until(stamp) < 5*time.Second
			if err := r.Commit(next, pair.Block, pair.Results, live); err != nil {
				return err
			}
			next++
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		case <-sub.Canceled():
			return errors.New("Comet subscription canceled")
		case _, ok := <-sub.Out():
			if !ok {
				return errors.New("Comet event bus closed")
			}
		}
	}
	return ctx.Err()
}

// ReadPair checks block identity, application root and chain linkage against
// one local state snapshot. Hosts can serve retained data without a second
// block cache or an RPC round trip.
func ReadPair(env *core.Environment, state cstate.State, next int64) (pair archivefeed.Pair, stamp time.Time, err error) {
	if env == nil || next < 1 || next > state.LastBlockHeight {
		return pair, stamp, errors.New("height outside committed range")
	}
	b, err := env.Block(nil, &next)
	if err != nil || b == nil || b.Block == nil || b.Block.ChainID != state.ChainID || b.Block.Height != next || !bytes.Equal(b.Block.Hash(), b.BlockID.Hash) {
		return pair, stamp, errors.New("missing or inconsistent retained block")
	}
	results, err := env.BlockResults(nil, &next)
	if err != nil || results == nil || results.Height != next {
		return pair, stamp, errors.New("missing retained execution results")
	}
	root := state.AppHash
	if next < state.LastBlockHeight {
		meta := env.BlockStore.LoadBlockMeta(next + 1)
		if meta == nil || !meta.Header.LastBlockID.Equals(b.BlockID) {
			return pair, stamp, errors.New("invalid retained block linkage")
		}
		root = meta.Header.AppHash
	} else if !state.LastBlockID.Equals(b.BlockID) {
		return pair, stamp, errors.New("state and block store disagree")
	}
	if !bytes.Equal(root, results.AppHash) {
		return pair, stamp, errors.New("committed application root mismatch")
	}
	raw, err := cmtjson.Marshal(b)
	if err != nil {
		return pair, stamp, err
	}
	out, err := cmtjson.Marshal(results)
	if err != nil {
		return pair, stamp, err
	}

	return archivefeed.Pair{Block: raw, Results: out}, b.Block.Time, nil
}

// Observe sends an already committed event to a live feed. The node must
// filter replay events and run this outside the consensus callback.
func Observe(f *signals.Feed, event types.EventDataNewBlock, received time.Time) {
	b := event.Block
	if f == nil || b == nil || !f.Supports(b.ChainID) {
		return
	}
	response := &event.ResultFinalizeBlock
	var result, header []byte
	if len(response.TxResults) == len(b.Txs) && response.Size() <= 8<<20 {
		result, _ = cmtjson.Marshal(&rpctypes.ResultBlockResults{Height: b.Height, TxsResults: response.TxResults, FinalizeBlockEvents: response.Events})
	}
	if f.Configured() {
		header, _ = cmtjson.Marshal(b.Header)
	}
	var batch [][]byte
	if f.Wants("transactions") {
		batch = make([][]byte, len(b.Txs))
		for i := range b.Txs {
			batch[i] = b.Txs[i]
		}
	}
	f.PublishBlock(b.ChainID, b.Height, event.BlockID.Hash.String(), "local", received, result, header, batch)
}
