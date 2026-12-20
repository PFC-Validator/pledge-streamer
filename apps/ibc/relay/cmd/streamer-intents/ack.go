package main

import (
	"strconv"
	"time"

	abci "github.com/cometbft/cometbft/abci/types"
	channel "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
)

// AcknowledgePacket often emits only the envelope. Resolve it against
// an exact local send in the bounded observation window. Never guess data,
// accept contradictory bytes or promote this observation into a proof.
type sentPacket struct {
	packet channel.Packet
	at     time.Time
}

func (s *monitor) remember(q channel.Packet, at time.Time) {
	s.sent[s.next] = sentPacket{q, at}
	s.next = (s.next + 1) % len(s.sent)
}

func (s *monitor) lookupAck(e abci.Event, p path, at time.Time) (channel.Packet, bool) {
	var match channel.Packet
	a := map[string]string{}
	for _, kv := range e.Attributes {
		if _, dup := a[kv.Key]; dup || kv.Key == "packet_data" || kv.Key == "packet_data_hex" {
			return match, false
		}
		a[kv.Key] = kv.Value
	}
	if a["packet_src_port"] != "transfer" || a["packet_dst_port"] != "transfer" || a["packet_src_channel"] != p.Src || a["packet_dst_channel"] != p.Dst {
		return match, false
	}
	for _, v := range s.sent {
		q := v.packet
		if v.at.IsZero() || at.Before(v.at) || at.Sub(v.at) > 30*time.Minute || !p.matches(q) ||
			strconv.FormatUint(q.Sequence, 10) != a["packet_sequence"] || q.TimeoutHeight.String() != a["packet_timeout_height"] ||
			strconv.FormatUint(q.TimeoutTimestamp, 10) != a["packet_timeout_timestamp"] {
			continue
		}
		if match.Sequence != 0 {
			return channel.Packet{}, false
		}
		match = q
	}
	return match, match.Sequence != 0
}
