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

	"github.com/PFC-Validator/pledge-streamer/reader"
	"github.com/PFC-Validator/pledge-streamer/signals"
	abci "github.com/cometbft/cometbft/abci/types"
	cmtjson "github.com/cometbft/cometbft/libs/json"
	core "github.com/cometbft/cometbft/rpc/core"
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
			b, err := env.Block(nil, &next)
			if err != nil || b == nil || b.Block == nil || b.Block.Height != next || !bytes.Equal(b.Block.Hash(), b.BlockID.Hash) {
				return errors.New("missing or inconsistent retained block")
			}
			results, err := env.BlockResults(nil, &next)
			if err != nil || results == nil {
				return errors.New("missing retained execution results")
			}
			root := state.AppHash
			if next < state.LastBlockHeight {
				meta := env.BlockStore.LoadBlockMeta(next + 1)
				if meta == nil || !meta.Header.LastBlockID.Equals(b.BlockID) {
					return errors.New("invalid retained block linkage")
				}
				root = meta.Header.AppHash
			} else if !state.LastBlockID.Equals(b.BlockID) {
				return errors.New("state and block store disagree")
			}
			if !bytes.Equal(root, results.AppHash) {
				return errors.New("committed application root mismatch")
			}
			raw, err := cmtjson.Marshal(b)
			if err != nil {
				return err
			}
			out, err := cmtjson.Marshal(results)
			if err != nil {
				return err
			}
			live := !env.ConsensusReactor.WaitSync() && next == state.LastBlockHeight && time.Since(b.Block.Time) < time.Minute && time.Until(b.Block.Time) < 5*time.Second
			if err := r.Commit(next, raw, out, live); err != nil {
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
