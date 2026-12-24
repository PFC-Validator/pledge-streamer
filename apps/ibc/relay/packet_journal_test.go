package relay

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	cm "github.com/cometbft/cometbft/types"
	cl "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	ch "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	"github.com/stretchr/testify/require"
)

func timeoutJournal(t *testing.T) (*ledger, ibc.Route, Job) {
	t.Helper()
	l, err := openLedger(filepath.Join(t.TempDir(), "journal"), "phoenix-1", "account", 3)
	require.NoError(t, err)
	t.Cleanup(func() { l.lock.Close() })
	r := example(t, "phoenix-1").Routes[0]
	return l, r, Job{Kind: "timeout", Hint: ibc.Event{Src: r.A, Dst: r.B, Kind: ibc.Send, Height: 20, Sequence: "12"}}
}

func TestPacketJournalRejectsSwappedAndCorruptRecords(t *testing.T) {
	l, r, j := timeoutJournal(t)
	_, err := l.loadPacket(j)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.NoError(t, os.Mkdir(l.packetDir(), 0700))
	require.NoError(t, os.Chmod(l.packetDir(), 0770))
	require.NoError(t, checkPacketDir(l.packetDir()))
	info, err := os.Stat(l.packetDir())
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0700), info.Mode().Perm())
	file := filepath.Join(l.packetDir(), packetName(j))
	p := ch.NewPacket([]byte("original"), 12, "transfer", r.A.Channel, "transfer", r.B.Channel, cl.ZeroHeight(), 123)
	for _, change := range []func(*ch.Packet){
		func(p *ch.Packet) { p.Sequence++ },
		func(p *ch.Packet) { p.DestinationChannel = "channel-111" },
		func(p *ch.Packet) { p.SourcePort = "other" },
		func(p *ch.Packet) { p.Data = make([]byte, 65537) },
	} {
		bad := p
		change(&bad)
		raw, err := bad.Marshal()
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(file, raw, 0600))
		_, err = l.loadPacket(j)
		require.Error(t, err)
	}
	for _, raw := range [][]byte{{0xff}, make([]byte, maxPacketRecord+1)} {
		require.NoError(t, os.WriteFile(file, raw, 0600))
		_, err := l.loadPacket(j)
		require.Error(t, err)
	}
	// No open jobs after restart. Remove leftover private packets and temps.
	tmp := filepath.Join(l.packetDir(), ".writing-interrupted")
	require.NoError(t, os.WriteFile(tmp, nil, 0600))
	other := filepath.Join(l.packetDir(), "other.packet")
	require.NoError(t, os.WriteFile(other, nil, 0600))
	require.NoError(t, reconcilePackets(t.Context(), l.packetDir(), nil, nil))
	require.FileExists(t, other)
	require.NoFileExists(t, file)
	require.NoFileExists(t, tmp)
}

func TestTimeoutQueueFullDrainsAndRetries(t *testing.T) {
	l, r, j := timeoutJournal(t)
	for i := range maxJobs {
		item := j
		item.Hint.Sequence = fmt.Sprint(i + 100)
		l.Queue[item.id()] = item
	}
	l.reindex()
	local := ibc.Snapshot{Events: []ibc.Event{j.Hint}}
	require.ErrorIs(t, l.observeSends([]ibc.Route{r}, local), errQueueFull)
	require.Len(t, l.Queue, maxJobs)
	require.NotContains(t, l.Queue, j.id())
	received := j.Hint
	received.Kind, received.Sequence = ibc.Receive, "100"
	todo, err := l.track(r, local, ibc.Snapshot{Events: []ibc.Event{received}}, []Job{j})
	require.ErrorIs(t, err, errQueueFull)
	require.Len(t, todo, maxJobs-1)
	require.NoError(t, l.observeSends([]ibc.Route{r}, local))
	require.Len(t, l.Queue, maxJobs)
	require.Contains(t, l.Queue, j.id())
}

func TestTimeoutReservationRetainsJobUntilConfirmation(t *testing.T) {
	l, r, j := timeoutJournal(t)
	local := ibc.Snapshot{Events: []ibc.Event{j.Hint}}
	require.NoError(t, l.observeSends([]ibc.Route{r}, local))
	hash := fmt.Sprintf("%X", cm.Tx("submitted").Hash())
	require.NoError(t, l.reserve(j.id(), tx.Result{TimeoutHeight: 42, Hash: hash}))
	todo, err := l.track(r, local, ibc.Snapshot{}, nil)
	require.NoError(t, err)
	require.Empty(t, todo)
	require.Contains(t, l.Queue, j.id())
	require.NoError(t, l.confirm(t.Context(), testBlocks{}, 43))
	require.NotContains(t, l.Queue, j.id())
	require.Contains(t, l.Attempts, j.id())
}
