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
		c := change{ID: id, Outcome: &o}
		l.Outcomes[id] = o
		if o.Status == "committed" {
			l.remove(&c, id)
		}
		l.Pending = ""
		l.scanned = 0
		slog.Info("relay outcome", "id", id, "hash", r.Hash, "status", o.Status, "height", o.Height, "code", o.Code)
		return l.persist(c)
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

const maxJobs = 4096

var errQueueFull = errors.New("outstanding relay queue is full")

// Persist new jobs as one batch. At capacity keep processing existing jobs
// so a full queue can drain. Never evict an older open packet to make room.
func (l *ledger) enqueue(todo []Job) (c change, gap error) {
	if len(todo) == 0 {
		return c, nil
	}
	counts, timeouts := l.index.counts, l.index.timeouts
	live := counts["recv"] + counts["ack"]
	for _, j := range todo {
		id := j.id()
		if _, ok := l.Attempts[id]; ok {
			continue
		}
		if _, ok := l.Queue[id]; ok {
			continue
		}
		if j.Kind == "timeout" {
			channel := j.Hint.Src.Channel
			if timeouts[channel] >= l.timeoutLimit(channel) {
				gap = errQueueFull
				continue
			}
			c.packetsDirty = true
		} else {
			if live >= maxJobs {
				gap = errQueueFull
				continue
			}
			live++
		}
		l.Queue[id] = j
		l.index.add(id, j)
		c.Added = append(c.Added, j)
	}
	return c, gap
}

// Capture sends without waiting for peer availability. Remember only the
// current observer window so peer receipts don't cause repeated requeues.
func (l *ledger) observeSends(routes []ibc.Route, local ibc.Snapshot) error {
	current := make(map[ibc.Event]bool)
	var todo []Job
	for _, e := range local.Events {
		if e.Kind != ibc.Send || e.Src.Chain != l.Chain {
			continue
		}
		current[e] = true
		if l.observed[e] {
			continue
		}
		j := Job{Kind: "timeout", Hint: e}
		for _, r := range paths(routes, l.Chain, e.Dst.Chain) {
			if matches(j, r.A, r.B) && !terminal(j, local) {
				todo = append(todo, j)
				break
			}
		}
	}
	c, gap := l.enqueue(todo)
	if l.updateCoverage(todo, local, current) {
		c.Coverage = l.Coverage
	}
	l.observed = current
	if err := l.persist(c); err != nil {
		return err
	}
	return gap
}

// Keep outstanding hints across observer eviction and worker restarts.
func (l *ledger) track(r ibc.Route, local, peer ibc.Snapshot, todo []Job) ([]Job, error) {
	c, gap := l.enqueue(todo)
	if l.settleRejected(r, peer) {
		c.Coverage = l.Coverage
	}
	var result []Job
	for id := range l.index.byChannel[r.A.Channel] {
		j := l.Queue[id]
		if !matches(j, r.A, r.B) {
			continue
		}
		_, spent := l.Attempts[id]
		received := j.Kind == "timeout" && terminal(Job{"recv", j.Hint}, peer)
		if terminal(j, local) || received || (spent && j.Kind != "timeout") {
			l.remove(&c, id)
			continue
		}
		// Retain the record across an ambiguous timeout broadcast, but
		// never schedule another signature for a reserved action.
		if !spent {
			result = append(result, j)
		}
	}
	if err := l.persist(c); err != nil {
		return nil, err
	}
	return result, gap
}
