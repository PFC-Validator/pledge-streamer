package relay

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	ctypes "github.com/cometbft/cometbft/rpc/core/types"
)

type blocks interface {
	Block(context.Context, *int64) (*ctypes.ResultBlock, error)
	BlockResults(context.Context, *int64) (*ctypes.ResultBlockResults, error)
}
type outcome struct {
	Height int64  `json:"height"`
	Code   uint32 `json:"code"`
	Status string `json:"status"`
}

// CheckTx only confirms mempool acceptance. Match the hash and result index
// in a committed local block before freeing the account sequence early.
func (l *ledger) confirm(ctx context.Context, node blocks, tip int64) error {
	id := l.Pending
	if id == "" {
		return nil
	}
	r := l.Attempts[id]
	if r.TimeoutHeight <= tx.ValidBlocks || tip < 1 {
		return errors.New("invalid transaction validity window")
	}
	start := int64(r.TimeoutHeight-tx.ValidBlocks) + 1
	end := int64(r.TimeoutHeight)
	record := func(o outcome) error {
		l.Outcomes[id] = o
		l.Pending = ""
		l.scanned = 0
		slog.Info("relay outcome", "id", id, "hash", r.Hash, "status", o.Status, "height", o.Height, "code", o.Code)
		return l.save()
	}
	if r.Hash != "" {
		for i := max(start, l.scanned+1); i <= min(tip, end); i++ {
			b, err := node.Block(ctx, &i)
			if err != nil || b == nil || b.Block == nil || b.Block.Height != i || b.Block.ChainID != l.Chain {
				if tip > end {
					break
				}
				return errors.New("cannot verify local relay block")
			}
			for index, raw := range b.Block.Txs {
				if fmt.Sprintf("%X", raw.Hash()) != r.Hash {
					continue
				}
				br, err := node.BlockResults(ctx, &i)
				if err != nil || br == nil || br.Height != i || index >= len(br.TxsResults) || br.TxsResults[index] == nil {
					if tip > end {
						return record(outcome{Height: i, Status: "included_result_unknown"})
					}
					return errors.New("cannot verify local relay result")
				}
				code := br.TxsResults[index].Code
				status := "committed"
				if code != 0 {
					status = "failed"
				}
				return record(outcome{Height: i, Code: code, Status: status})
			}
			l.scanned = i
		}
	}
	if tip > end {
		return record(outcome{Status: "window_closed_unconfirmed"})
	}
	return nil
}

// Keep outstanding hints across observer eviction and worker restarts. Only
// public identifiers are persisted. The original block must remain available.
func (l *ledger) track(r ibc.Route, local, peer ibc.Snapshot, todo []Job) ([]Job, error) {
	dirty := false
	for _, j := range todo {
		id := j.id()
		if _, ok := l.Attempts[id]; ok {
			continue
		}
		if _, ok := l.Queue[id]; !ok {
			if len(l.Queue) >= 4096 {
				return nil, errors.New("outstanding relay queue is full")
			}
			l.Queue[id] = j
			dirty = true
		}
	}
	var result []Job
	for id, j := range l.Queue {
		if !matches(j, r.A, r.B) {
			continue
		}
		_, spent := l.Attempts[id]
		if spent || terminal(j, local) || j.Kind == "timeout" && terminal(Job{"recv", j.Hint}, peer) {
			delete(l.Queue, id)
			dirty = true
			continue
		}
		result = append(result, j)
	}
	if dirty {
		return result, l.save()
	}
	return result, nil
}
