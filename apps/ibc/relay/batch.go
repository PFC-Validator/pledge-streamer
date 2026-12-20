package relay

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
)

// The queue is a map on disk. Use a stable order across restarts and keep
// old work ahead of new traffic. Timeouts use local rather than peer events.
func orderJobs(todo []Job) {
	sort.SliceStable(todo, func(i, j int) bool {
		a, b := todo[i], todo[j]
		if (a.Kind == "timeout") != (b.Kind == "timeout") {
			return b.Kind == "timeout"
		}
		if a.Hint.Height != b.Hint.Height {
			return a.Hint.Height < b.Hint.Height
		}
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		if len(a.Hint.Sequence) != len(b.Hint.Sequence) {
			return len(a.Hint.Sequence) < len(b.Hint.Sequence)
		}
		return a.Hint.Sequence < b.Hint.Sequence
	})
}

func blockJobs(todo []Job, state map[string]mark, limit int, now time.Time) []Job {
	if len(todo) == 0 || todo[0].Kind == "timeout" || limit < 2 {
		return nil
	}
	batch := make([]Job, 0, min(limit, len(todo)))
	for _, j := range todo {
		if j.Kind == "timeout" || j.Hint.Height != todo[0].Hint.Height || len(batch) >= limit {
			break
		}
		m := state[j.id()]
		if !m.done && !now.Before(m.next) {
			batch = append(batch, j)
		}
	}
	return batch
}

// A group shares one account sequence and one hash. Save every member in
// the same atomic ledger rewrite before the signer can be called.
func (l *ledger) reserveGroup(ids []string, r tx.Result) error {
	if l.failed || len(ids) < 2 || len(ids) > tx.MaxBatch || l.Pending != "" || r.TimeoutHeight == 0 || (l.limit >= 0 && len(ids) > l.limit-len(l.Attempts)) {
		return errors.New("invalid batch reservation")
	}
	seen := make(map[string]bool, len(ids))
	for _, id := range ids {
		if _, spent := l.Attempts[id]; spent || id == "" || seen[id] {
			return errors.New("duplicate or reserved packet")
		}
		seen[id] = true
	}
	for _, id := range ids {
		l.Attempts[id] = r
	}
	l.Pending = ids[0]
	l.PendingBatch = append([]string(nil), ids...)
	return l.save()
}

func (l *ledger) validPendingGroup() bool {
	if len(l.PendingBatch) == 0 {
		return true
	}
	if len(l.PendingBatch) < 2 || len(l.PendingBatch) > tx.MaxBatch || l.Pending == "" || l.Pending != l.PendingBatch[0] {
		return false
	}
	seen := map[string]bool{}
	for _, id := range l.PendingBatch {
		if id == "" || seen[id] || l.Attempts[id] != l.Attempts[l.Pending] {
			return false
		}
		seen[id] = true
	}
	return true
}

func (w *worker) attemptBlock(ctx context.Context, r ibc.Route, group []Job) error {
	ctx, cancel := context.WithTimeout(ctx, 18*time.Second)
	defer cancel()
	l := w.ledger
	if w.cfg.Tx == nil || (w.cfg.Tx.Broadcast && l == nil) {
		return errors.New("missing transaction policy or live journal")
	}
	msgs, err := l.prepareBlock(ctx, w.target, w.peers[r.B.Chain], r.A, r.B, group, w.signer)
	if err != nil {
		return err
	}
	ids := make([]string, len(group))
	for i, j := range group {
		ids[i] = j.id()
	}
	persist := func(r tx.Result) error {
		for _, id := range ids {
			l.Attempts[id] = r
		}
		return l.save()
	}
	result, err := tx.SubmitBlock(ctx, w.execution, *w.cfg.Tx, msgs, func(r tx.Result) error { return l.reserveGroup(ids, r) }, persist)
	if result.Broadcast {
		if e := persist(result); e != nil {
			return e
		}
	}
	slog.Info("block relay transaction", "ids", ids, "block", group[0].Hint.Height, "updates", len(msgs)-len(ids), "fee", result.Fee, "gas", result.GasLimit, "hash", result.Hash, "check_tx_accepted", result.Broadcast, "error", err)
	return err
}
