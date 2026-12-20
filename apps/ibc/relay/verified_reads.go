package relay

import (
	"context"
	"sync"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	cbytes "github.com/cometbft/cometbft/libs/bytes"
	rpc "github.com/cometbft/cometbft/rpc/client"
	core "github.com/cometbft/cometbft/rpc/core/types"
	"golang.org/x/sync/singleflight"
)

// One immutable signed header per cache. All responses have passed the
// store proof checks against its AppHash, including non-membership.
type recentReads struct {
	pending *pendingReads
	results *core.ResultBlockResults
	mu      sync.Mutex
	queries map[string]*core.ResultABCIQuery
	size    int
	group   singleflight.Group
}

func (s checkedStore) ABCIQueryWithOptions(ctx context.Context, path string, key cbytes.HexBytes, opts rpc.ABCIQueryOptions) (*core.ResultABCIQuery, error) {
	if s.recent == nil || path != "/store/ibc/key" || opts.Height != s.header.Height-1 || len(key) == 0 || len(key) > 512 {
		return s.verified(ctx, path, key, opts)
	}
	c := s.recent
	k := string(key)
	v, e, _ := c.group.Do(k, func() (any, error) {
		c.mu.Lock()
		hit := c.queries[k]
		c.mu.Unlock()
		if hit != nil {
			return hit, nil
		}
		r, err := s.verified(ctx, path, key, opts)
		if err != nil {
			return nil, err
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		n := r.Response.Size()
		if len(c.queries) < 64 && c.size+n <= 1<<20 {
			if c.queries == nil {
				c.queries = make(map[string]*core.ResultABCIQuery)
			}
			c.queries[k] = r
			c.size += n
		}
		return r, nil
	})
	if e != nil {
		return nil, e
	}
	return v.(*core.ResultABCIQuery), nil
}

// Retry only the pinned provider read. The result/root checks still apply.
func resultRead(ctx context.Context, n Source, h int64) (*core.ResultBlockResults, error) {
	r, e := n.BlockResults(ctx, &h)
	if e == nil {
		return r, nil
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(45 * time.Millisecond):
	}
	return n.BlockResults(ctx, &h)
}
func (o *onlyReader) publish(s ibc.Snapshot, height int64, cache *recentReads) {
	if o.recent == nil {
		o.recent = make(map[int64]*recentReads)
	}
	o.recent[height] = cache
	for h := range o.recent {
		if h <= height-6 {
			delete(o.recent, h)
		}
	}
	o.published = s
}
func (o *onlyReader) reads(height int64) *recentReads {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.recent[height]
}
