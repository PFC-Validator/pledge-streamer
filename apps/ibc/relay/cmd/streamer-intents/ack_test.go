package main

import (
	"testing"
	"time"

	abci "github.com/cometbft/cometbft/abci/types"
	core "github.com/cometbft/cometbft/rpc/core/types"
)

func TestAckWithoutPacketData(t *testing.T) {
	s, m := pair()
	s.Network = m.Source
	s.Chain = m.SrcChain
	s.queue = make(chan message, 5)
	now := time.Now()
	e := abci.Event{Type: "acknowledge_packet"}
	for k, v := range map[string]string{
		"packet_src_port": "transfer", "packet_dst_port": "transfer", "packet_src_channel": m.Src, "packet_dst_channel": m.Dst,
		"packet_sequence": "10", "packet_timeout_height": "1-1000", "packet_timeout_timestamp": "0",
	} {
		e.Attributes = append(e.Attributes, abci.EventAttribute{Key: k, Value: v})
	}
	if _, ok := s.lookupAck(e, m.path, now); ok {
		t.Fatal("missing original")
	}
	s.remember(m.Packet, now)
	if _, ok := s.lookupAck(e, m.path, now.Add(time.Hour)); ok {
		t.Fatal("expired")
	}
	b := &core.ResultBlockResults{Height: 105, TxsResults: []*abci.ExecTxResult{{Events: []abci.Event{e}}}}
	s.scan(b, now)
	select {
	case got := <-s.queue:
		if got.Phase != e.Type || string(got.Packet.Data) != string(m.Packet.Data) {
			t.Fatal("wrong ACK")
		}
	default:
		t.Fatal("no ACK")
	}
	e.Attributes = append(e.Attributes, abci.EventAttribute{Key: "packet_data", Value: ""})
	if _, ok := s.lookupAck(e, m.path, now); ok {
		t.Fatal("malformed data")
	}
	e.Attributes = e.Attributes[:len(e.Attributes)-1]
	s.sent[0].packet.TimeoutTimestamp = 2
	if _, ok := s.lookupAck(e, m.path, now); ok {
		t.Fatal("changed timeout")
	}
}
