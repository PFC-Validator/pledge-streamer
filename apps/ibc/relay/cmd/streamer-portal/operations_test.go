package main

import (
	"github.com/stretchr/testify/require"
	"testing"
)

func TestOperationSlots(t *testing.T) {
	var o operationStats
	o.index(11, 1, "Streamer")
	o.index(12, 1, "Streamer")
	o.index(11, 2, "Hermes")
	o.index(11, 0, "Streamer")
	o.index(0, 2, "Streamer")
	o.index(11, 1, "Streamer")
	o.index(11, 2, "Unknown")
	o.index(11, 2, "Streamer")
	o.finish()
	require.Equal(t, 6, o.Indexed)
	require.Equal(t, 2, o.Batches)
	require.Equal(t, 5, o.Batched)
	require.Equal(t, 3, o.Largest)
	require.Equal(t, 1, o.Streamer)
	require.Nil(t, o.slots)
}

func TestOperationReport(t *testing.T) {
	a, err := NewAnalytics([]Feed{{Chain: "src"}, {Chain: "dst"}}, "")
	require.NoError(t, err)
	p := discoveredPath{packetPath: packetPath{"src", "dst", "channel-5", "channel-8"}, SourcePort: "transfer", DestinationPort: "transfer"}
	a.discovery.packets = make(map[discoveredPath]map[uint64]packetTimes)
	a.discovery.packets[p] = map[uint64]packetTimes{
		1: {Recv: 9990, RecvHeight: 99, RecvPosition: 2, RecvSigner: "alice", Ack: 9991, AckHeight: 99, AckPosition: 2, AckSigner: "bob"},
		2: {Recv: 9990, RecvHeight: 99, RecvPosition: 2, RecvSigner: "alice"},
		3: {Recv: 9990, RecvHeight: 99, RecvPosition: 0, RecvSigner: "alice"},
		4: {Timeout: 9950, Send: 5000},
		5: {Timeout: 9980},
		6: {Timeout: 9991, Send: 9989, Estimated: true},
		7: {Timeout: 8000, Send: 5000},
	}
	r := a.report(10000, 1200, "", "")
	require.Equal(t, 1, r.Chains[1].Operations.Batches)
	require.Equal(t, 2, r.Chains[1].Operations.Indexed)
	require.Zero(t, r.Chains[0].Operations.Batches)
	age := r.Chains[0].Operations.TimeoutAge
	require.Equal(t, 3, age.Count)
	require.Equal(t, 1, age.Samples)
	require.Equal(t, int64(4950), *age.P50)
	require.Contains(t, string(r.metrics()), `streamer_portal_window_batches{chain="dst"} 1`)
}
