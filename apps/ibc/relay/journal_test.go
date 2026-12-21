package relay

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	cm "github.com/cometbft/cometbft/types"
	"github.com/stretchr/testify/require"
)

func reopenJournal(t *testing.T, l *ledger) *ledger {
	t.Helper()
	require.NoError(t, l.lock.Close())
	next, err := openLedger(l.file, l.Chain, l.Account, l.limit)
	require.NoError(t, err)
	t.Cleanup(func() { next.lock.Close() })
	require.Equal(t, l.Queue, next.Queue)
	require.Equal(t, l.Attempts, next.Attempts)
	require.Equal(t, l.Outcomes, next.Outcomes)
	require.Equal(t, l.Pending, next.Pending)
	require.Equal(t, l.Coverage, next.Coverage)
	return next
}

func TestJournalReplayAndCompaction(t *testing.T) {
	l, r, j := timeoutJournal(t)
	require.NoError(t, l.observeSends([]ibc.Route{r}, ibc.Snapshot{Events: []ibc.Event{j.Hint}}))
	result := tx.Result{TimeoutHeight: 42}
	require.NoError(t, l.reserve(j.id(), result))
	l = reopenJournal(t, l)
	require.Error(t, l.reserve("different", result))
	result.Hash = fmt.Sprintf("%X", cm.Tx("submitted").Hash())
	result.Broadcast = true
	l.Attempts[j.id()] = result
	require.NoError(t, l.persist(change{ID: j.id(), Attempt: &result}))
	l = reopenJournal(t, l)
	require.NoError(t, l.confirm(t.Context(), testBlocks{}, 24))
	l = reopenJournal(t, l)
	require.Empty(t, l.Queue)
	require.Equal(t, "committed", l.Outcomes[j.id()].Status)
	require.Error(t, l.reserve(j.id(), result))
	l.tail = maxTail
	require.NoError(t, l.reserve("second", result))
	require.Zero(t, l.tail)
	l = reopenJournal(t, l)
	require.NoError(t, l.confirm(t.Context(), testBlocks{code: 8}, 24))
	l = reopenJournal(t, l)
	require.Error(t, l.reserve("second", result))
	require.Error(t, l.reserve(j.id(), result))
}

func TestJournalLegacyMigration(t *testing.T) {
	l, r, j := timeoutJournal(t)
	l.Queue[j.id()] = j
	l.Attempts["prior"] = tx.Result{TimeoutHeight: 42}
	l.Pending = "prior"
	legacy, err := json.Marshal(l)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(l.file, legacy, 0600))
	l = reopenJournal(t, l)
	require.Error(t, l.reserve("next", tx.Result{TimeoutHeight: 42}))
	require.NoError(t, l.confirm(t.Context(), testBlocks{}, 43))
	raw, err := os.ReadFile(l.file)
	require.NoError(t, err)
	require.False(t, json.Valid(raw))
	l = reopenJournal(t, l)
	require.Error(t, l.reserve("prior", tx.Result{TimeoutHeight: 42}))
	terminal := j.Hint
	terminal.Kind = ibc.Timeout
	_, err = l.track(r, ibc.Snapshot{Events: []ibc.Event{terminal}}, ibc.Snapshot{}, nil)
	require.NoError(t, err)
	require.Empty(t, reopenJournal(t, l).Queue)
}

func TestJournalRejectsDamagedTail(t *testing.T) {
	l, _, _ := timeoutJournal(t)
	before := l.size
	require.NoError(t, l.reserve("packet", tx.Result{TimeoutHeight: 42}))
	raw, err := os.ReadFile(l.file)
	require.NoError(t, err)
	require.NoError(t, l.lock.Close())
	corrupt := append([]byte(nil), raw...)
	corrupt[len(corrupt)-2] ^= 1
	for _, b := range [][]byte{raw[:before], raw[:len(raw)-1], append(raw, 0), corrupt, []byte("{}")} {
		require.NoError(t, os.WriteFile(l.file, b, 0600))
		_, err = openLedger(l.file, l.Chain, l.Account, l.limit)
		require.Error(t, err)
	}
}

func TestJournalFailedAppendStopsSigner(t *testing.T) {
	l, _, _ := timeoutJournal(t)
	require.NoError(t, os.Rename(l.file, filepath.Join(filepath.Dir(l.file), "moved")))
	require.Error(t, l.reserve("packet", tx.Result{TimeoutHeight: 42}))
	require.True(t, l.failed)
	require.Error(t, l.persist(change{}))
}

func TestReservationWriteIndependentOfQueue(t *testing.T) {
	l, _, j := timeoutJournal(t)
	for i := range maxJobs {
		j.Hint.Sequence = fmt.Sprint(i + 1)
		l.Queue[j.id()] = j
	}
	l.reindex()
	require.NoError(t, l.save())
	l.packets = make(chan []Job, 1)
	before, err := os.Stat(l.file)
	require.NoError(t, err)
	require.NoError(t, l.reserve("packet", tx.Result{TimeoutHeight: 42}))
	after, err := os.Stat(l.file)
	require.NoError(t, err)
	require.True(t, os.SameFile(before, after))
	require.Positive(t, after.Size()-before.Size())
	require.Less(t, after.Size()-before.Size(), int64(512))
	require.Empty(t, l.packets)
	reopenJournal(t, l)
}

// A change can add and retire the same job, and a receive is indexed by its
// destination. Check both properties after replay, not just in memory.
func TestJournalMixedRouteIndex(t *testing.T) {
	l, r, send := timeoutJournal(t)
	other := example(t, l.Chain).Routes[1]
	recv := Job{"recv", ibc.Event{Src: r.B, Dst: r.A, Kind: ibc.Send, Sequence: "1", Height: 1}}
	ack := Job{"ack", send.Hint}
	ack.Hint.Kind = ibc.WriteAck
	stalled := send
	stalled.Hint.Src, stalled.Hint.Dst = other.A, other.B
	require.NoError(t, l.observeSends([]ibc.Route{other}, ibc.Snapshot{Events: []ibc.Event{stalled.Hint}}))
	end := ack.Hint
	end.Kind = ibc.Acknowledge
	todo, err := l.track(r, ibc.Snapshot{Events: []ibc.Event{end}}, ibc.Snapshot{}, []Job{recv, ack})
	require.NoError(t, err)
	require.Equal(t, []Job{recv}, todo)
	l = reopenJournal(t, l)
	require.Equal(t, 1, l.index.counts["recv"])
	require.Zero(t, l.index.counts["ack"])
	require.Equal(t, 1, l.index.timeouts[other.A.Channel])
	todo, err = l.track(r, ibc.Snapshot{}, ibc.Snapshot{}, nil)
	require.NoError(t, err)
	require.Equal(t, []Job{recv}, todo)
	end = recv.Hint
	end.Kind = ibc.Receive
	_, err = l.track(r, ibc.Snapshot{Events: []ibc.Event{end}}, ibc.Snapshot{}, nil)
	require.NoError(t, err)
	require.Zero(t, l.index.counts["recv"])
	require.Equal(t, map[string]Job{stalled.id(): stalled}, reopenJournal(t, l).Queue)
}
