package main

import (
	"encoding/hex"
	sdk "github.com/cosmos/cosmos-sdk/types"
	"path/filepath"
	"strings"
	"testing"
)

func TestResumeCommittedOnlyForJournalOwner(t *testing.T) {
	r := run{dir: t.TempDir()}
	a := &side{profile: testnets["provider"], wallet: wallet{Address: "test"}}
	x := receipt{Chain: a.Chain, Address: a.Address, Height: 1}
	x.Tx.Hash = strings.Repeat("a", 64)
	if err := persist(filepath.Join(r.dir, "step.json"), x); err != nil {
		t.Fatal(err)
	}
	build := func() []sdk.Msg { t.Fatal("attempted to replay a completed action"); return nil }
	if r.sendStep("step", a, build).Height != 1 {
		t.Fatal("lost receipt")
	}
	a.Address = "other"
	rejected(t, func() { r.sendStep("step", a, build) })
}

func rejected(t *testing.T, f func()) {
	t.Helper()
	defer func() {
		if s, ok := recover().(stop); !ok || s.e == nil {
			t.Fatal("expected refusal")
		}
	}()
	f()
}

func TestPacketBinding(t *testing.T) {
	a := &side{profile: testnets["pledge-2"], wallet: wallet{Address: "sender"}, channel: "channel-1"}
	b := &side{profile: testnets["provider"], wallet: wallet{Address: "receiver"}, channel: "channel-2"}
	attrs := map[string]string{"packet_src_port": port, "packet_dst_port": port, "packet_src_channel": a.channel, "packet_dst_channel": b.channel, "packet_sequence": "5", "packet_timeout_timestamp": "123", "packet_timeout_height": "0-0"}
	x := receipt{Events: map[string]map[string]string{"send_packet": attrs}}
	raw := []byte(`{"sender":"sender","receiver":"receiver","denom":"uluna","amount":"1000"}`)
	attrs["packet_data_hex"] = hex.EncodeToString(raw)
	p := x.packet(a, b)
	if p.Sequence != 5 || string(p.Data) != string(raw) {
		t.Fatal("packet mutated")
	}
	x.matchPacket("send_packet", p)
	attrs["packet_dst_channel"] = "channel-3"
	rejected(t, func() { x.matchPacket("send_packet", p) })
	rejected(t, func() { x.packet(a, b) })
	attrs["packet_dst_channel"] = b.channel
	b.Address = "unrelated"
	rejected(t, func() { x.packet(a, b) })
	b.Address = "receiver"
	delete(attrs, "packet_data_hex")
	attrs["packet_data"] = `{"sender":"receiver","receiver":"sender","denom":"transfer/channel-2/uluna","amount":"1000"}`
	attrs["packet_src_channel"], attrs["packet_dst_channel"] = b.channel, a.channel
	x.packet(b, a)
	attrs["packet_data"] = strings.Replace(attrs["packet_data"], "channel-2", "channel-1", 1)
	rejected(t, func() { x.packet(b, a) })
}
