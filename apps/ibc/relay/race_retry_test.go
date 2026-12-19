package relay

import (
	"context"
	cb "github.com/cometbft/cometbft/libs/bytes"
	rpc "github.com/cometbft/cometbft/rpc/client"
	core "github.com/cometbft/cometbft/rpc/core/types"
	"github.com/stretchr/testify/require"
	"testing"
)

type delayedStore struct {
	Source
	requests []int64
	badKey   bool
}

func (s *delayedStore) ABCIQueryWithOptions(_ context.Context, _ string, key cb.HexBytes, o rpc.ABCIQueryOptions) (*core.ResultABCIQuery, error) {
	s.requests = append(s.requests, o.Height)
	r := new(core.ResultABCIQuery)
	r.Response.Height = o.Height
	r.Response.Key = key
	if s.badKey {
		r.Response.Key = []byte("other")
	} else if len(s.requests) == 1 {
		r.Response.Code = 1
	} else {
		r.Response.Value = []byte("ok")
	}
	return r, nil
}
func TestDelayedTargetStore(t *testing.T) {
	s := new(delayedStore)
	n := &raceSource{s, raceReads{trace: &raceTrace{}}, "target"}
	for range 2 {
		v, e := read(context.Background(), n, []byte("channel"), 57)
		require.NoError(t, e)
		require.Equal(t, "ok", string(v))
	}
	require.Equal(t, []int64{57, 57}, s.requests)
	require.Positive(t, n.trace.snapshot()["target_store_retry"])
	s.badKey = true
	_, err := read(context.Background(), n, []byte("channel"), 58)
	require.ErrorContains(t, err, "key or height mismatch")
}
func TestTargetStoreCancelAndProof(t *testing.T) {
	s := new(delayedStore)
	n := &raceSource{s, raceReads{trace: &raceTrace{}}, "target"}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := read(ctx, n, []byte("channel"), 11)
	require.ErrorIs(t, err, context.Canceled)
	_, err = read(context.Background(), n, []byte("channel"), 11)
	require.NoError(t, err)
	s.requests = nil
	r, err := n.ABCIQueryWithOptions(context.Background(), "/store/ibc/key", []byte("channel"), rpc.ABCIQueryOptions{Height: 10, Prove: true})
	require.NoError(t, err)
	require.NotZero(t, r.Response.Code)
	require.Len(t, s.requests, 1)
}
