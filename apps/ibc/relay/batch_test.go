package relay

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	cm "github.com/cometbft/cometbft/types"
	"github.com/stretchr/testify/require"
)

func TestBlockSelection(t *testing.T) {
	r := example(t, "phoenix-1").Routes[0]
	recv := func(h int64, s string) Job {
		return Job{"recv", ibc.Event{Src: r.B, Dst: r.A, Height: h, Kind: ibc.Send, Sequence: s}}
	}
	a, b, c, d := recv(8, "10"), recv(8, "9"), recv(9, "11"), recv(8, "8")
	timeout := Job{"timeout", ibc.Event{Src: r.A, Dst: r.B, Height: 8, Kind: ibc.Send, Sequence: "1"}}
	todo := []Job{timeout, c, a, d, b}
	orderJobs(todo)
	require.Equal(t, []Job{d, b, a, c, timeout}, todo)
	now := time.Now()
	require.Equal(t, []Job{d, b}, blockJobs(todo, nil, 2, now))
	require.Equal(t, []Job{d, a}, blockJobs(todo, map[string]mark{b.id(): {next: now.Add(time.Second)}}, 8, now))
	require.Empty(t, blockJobs(todo, nil, 1, now))
	var l *ledger
	wrong := a
	wrong.Hint.Dst.Channel = "channel-9999"
	for _, bad := range [][]Job{{a, c}, {a, a}, {a, wrong}, {a, timeout}} {
		_, err := l.prepareBlock(t.Context(), nil, nil, r.A, r.B, bad, "")
		require.Error(t, err)
	}
}

func TestBlockReservationRestart(t *testing.T) {
	for _, tc := range []struct {
		raw, status string
		code        uint32
	}{{"submitted", "committed", 0}, {"submitted", "failed", 9}, {"", "window_closed_unconfirmed", 0}} {
		t.Run(tc.status, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "journal")
			open := func() *ledger { l, err := openLedger(path, "phoenix-1", "test", 2); require.NoError(t, err); return l }
			l := open()
			r := tx.Result{TimeoutHeight: 42}
			ids := []string{"recv/1", "ack/2"}
			require.Error(t, l.reserveGroup([]string{"x", "x"}, r))
			require.Error(t, l.reserveGroup([]string{"a", "b", "c"}, r))
			require.Empty(t, l.Attempts)
			for _, id := range ids {
				l.Queue[id] = Job{}
			}
			require.NoError(t, l.reserveGroup(ids, r))
			if tc.raw != "" {
				r.Hash = fmt.Sprintf("%X", cm.Tx(tc.raw).Hash())
				for _, id := range ids {
					l.Attempts[id] = r
				}
				require.NoError(t, l.save())
			}
			require.NoError(t, l.lock.Close())
			l = open()
			defer l.lock.Close()
			require.Equal(t, ids, l.PendingBatch)
			require.NoError(t, l.confirm(t.Context(), testBlocks{}, 23))
			require.NotEmpty(t, l.Pending)
			require.NoError(t, l.confirm(t.Context(), testBlocks{tc.code}, 43))
			require.Empty(t, l.PendingBatch)
			require.Empty(t, l.Pending)
			for _, id := range ids {
				require.Equal(t, tc.status, l.Outcomes[id].Status)
				require.Equal(t, tc.code, l.Outcomes[id].Code)
				require.Error(t, l.reserve(id, r))
				if tc.status == "committed" {
					require.NotContains(t, l.Queue, id)
				}
			}
		})
	}
}
