package light

import (
	"context"
	cm "github.com/cometbft/cometbft/types"
	host "github.com/cosmos/ibc-go/v8/modules/core/24-host"
	tm "github.com/cosmos/ibc-go/v8/modules/light-clients/07-tendermint"
	"sync"
)

// A worker owns a short, bounded cache. Entries are populated only after
// the entire set is verified against its expected consensus hash.
type ValidatorCache struct {
	mu   sync.Mutex
	sets map[string]*cm.ValidatorSet
}
type cacheKey struct{}

func (v *ValidatorCache) Context(ctx context.Context) context.Context {
	return context.WithValue(ctx, cacheKey{}, v)
}
func Validators(ctx context.Context, rpc RPC, h int64, hash []byte) (*cm.ValidatorSet, error) {
	v, _ := ctx.Value(cacheKey{}).(*ValidatorCache)
	if v == nil || len(hash) != 32 {
		return fetchValidators(ctx, rpc, h, hash)
	}
	key := string(hash)
	v.mu.Lock()
	set := v.sets[key]
	v.mu.Unlock()
	if set != nil {
		return set.Copy(), nil
	}
	set, err := fetchValidators(ctx, rpc, h, hash)
	if err != nil {
		return nil, err
	}
	v.mu.Lock()
	if v.sets == nil || len(v.sets) >= 32 {
		v.sets = map[string]*cm.ValidatorSet{}
	}
	v.sets[key] = set.Copy()
	v.mu.Unlock()
	return set, nil
}

// PrefetchClient warms the two pinned state reads used by UpdateWithTime.
// Callers use a per-attempt RPC cache. The update builder validates both
// records independently before trusting the root.
func PrefetchClient(ctx context.Context, target RPC, height int64, id string) {
	var cs tm.ClientState
	if read(ctx, target, height, host.FullClientStateKey(id), "/ibc.lightclients.tendermint.v1.ClientState", &cs) != nil || cs.Validate() != nil {
		return
	}
	var state tm.ConsensusState
	_ = read(ctx, target, height, host.FullConsensusStateKey(id, cs.LatestHeight), "/ibc.lightclients.tendermint.v1.ConsensusState", &state)
}
