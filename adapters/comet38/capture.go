package comet38

import (
	"context"
	"errors"
	"github.com/PFC-Validator/pledge-streamer/archive"
	"github.com/PFC-Validator/pledge-streamer/reader"
	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/cometbft/cometbft/rpc/core"
)

// StoreWrite is the protobuf contract shared by both SDK store modules.
// Instantiating Listener with the host's concrete pointer type preserves the
// SDK listener signature without linking an SDK into Streamer.
type StoreWrite interface {
	GetStoreKey() string
	GetKey() []byte
	GetValue() []byte
	GetDelete() bool
}

// Listener hooks run on the consensus thread. Install them before startup.
// They may invalidate or pin local snapshots but must never block.
type Listener[T StoreWrite] struct {
	*reader.Journal
	BeforeFinalize func()
	AfterCommit    func(reader.Batch)
}

func (l *Listener[T]) ListenFinalizeBlock(_ context.Context, r abci.RequestFinalizeBlock, v abci.ResponseFinalizeBlock) error {
	if l.BeforeFinalize != nil {
		l.BeforeFinalize()
	}
	l.Finalize(r.Height, r.Hash, v.AppHash)
	return nil
}
func (l *Listener[T]) ListenCommit(_ context.Context, _ abci.ResponseCommit, writes []T) error {
	b, err := l.Commit(len(writes), func(i int) archive.StateRecord {
		w := writes[i]
		return archive.StateRecord{Store: w.GetStoreKey(), Key: w.GetKey(), Value: w.GetValue(), Delete: w.GetDelete()}
	})
	if b != nil && l.AfterCommit != nil {
		l.AfterCommit(*b)
	}
	return err
}

func retainedIdentity(env *core.Environment, chain string) reader.RetainedIdentity {
	return func(h int64) ([]byte, []byte, error) {
		meta := env.BlockStore.LoadBlockMeta(h)
		if meta == nil || meta.Header.Height != h || meta.Header.ChainID != chain {
			return nil, nil, errors.New("missing or mismatched retained block")
		}
		result, err := env.StateStore.LoadFinalizeBlockResponse(h)
		if err != nil || result == nil {
			return nil, nil, errors.New("missing finalize result")
		}
		return meta.BlockID.Hash, result.AppHash, nil
	}
}
