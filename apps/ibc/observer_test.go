package ibc

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

var a = End{Chain: "alpha-1", Channel: "channel-1"}
var b = End{Chain: "beta-1", Channel: "channel-9"}

func observer(t *testing.T, e End) *Observer {
	t.Helper()
	o, err := New(e.Chain, []Route{{a, b}})
	if err != nil {
		t.Fatal(err)
	}
	return o
}
func packet(kind, id string) string {
	return fmt.Sprintf(`{"type":"%s","attributes":[{"key":"packet_src_port","value":"transfer"},{"key":"packet_dst_port","value":"transfer"},{"key":"packet_src_channel","value":"channel-1"},{"key":"packet_dst_channel","value":"channel-9"},{"key":"packet_sequence","value":"%s"},{"key":"packet_data_hex","value":"PRIVATE"},{"key":"packet_ack_hex","value":"7b22726573756c74223a2241513d3d227d"}]}`, kind, id)
}
func add(o *Observer, h, ms int64, events ...string) {
	raw := fmt.Sprintf(`{"height":"%d","txs_results":[{"code":0,"events":[%s]}]}`, h, strings.Join(events, ","))
	o.Observe(o.s.Chain, h, "local", time.UnixMilli(ms), []byte(raw))
}
func TestLifecycle(t *testing.T) {
	x, y := observer(t, a), observer(t, b)
	const id = "18446744073709551615"
	add(x, 1, 1000, packet(Send, id), packet(Send, id))
	add(x, 2, 2000)
	add(x, 3, 7000, packet(Acknowledge, id))
	add(y, 20, 1500)
	add(y, 21, 2500)
	add(y, 22, 3500)
	add(y, 23, 4500, packet(Receive, id), packet(WriteAck, id))
	add(y, 23, 4600, packet(Receive, id))
	xs, ys := x.Snapshot(), y.Snapshot()
	d := Compare(a, b, xs, ys, time.UnixMilli(7200), 250*time.Millisecond)
	if !d.Ready || d.Sent != 1 || d.Received != 1 || d.Acknowledged != 1 || d.Errors != 0 || d.Earlier != 1 || d.Modeled != 1 || d.Latest.ModelHeight != 22 || *d.Median != 3500 || *d.AckMedian != 6000 || *d.Margin != 1000 || ys.Events[1].Ack != "success" {
		t.Fatalf("%+v %+v", d, ys)
	}
	if raw, _ := json.Marshal(ys); strings.Contains(string(raw), "PRIVATE") {
		t.Fatal("packet data escaped")
	}
	if Compare(a, b, xs, ys, time.UnixMilli(40000), 0).Ready {
		t.Fatal("stale feeds")
	}
	ys.Blocks = append(ys.Blocks[:1], ys.Blocks[2:]...)
	if Compare(a, b, xs, ys, time.UnixMilli(7200), 0).Modeled != 0 {
		t.Fatal("modeled across a missing block")
	}
}
func TestRejectAndBound(t *testing.T) {
	x := observer(t, a)
	p := packet(Send, "7")
	add(x, 1, 1000, packet(Receive, "7"), packet(Send, "0"), strings.Replace(p, "channel-9", "channel-8", 1), strings.Replace(p, "transfer", "other", 1))
	for _, src := range []string{"mempool", "fill"} {
		x.Observe(a.Chain, 2, src, time.UnixMilli(1100), []byte(`{"height":"2"}`))
	}
	x.Observe(a.Chain, 2, "local", time.UnixMilli(1200), []byte(fmt.Sprintf(`{"height":"2","txs_results":[{"code":5,"events":[%s]}]}`, p)))
	x.Observe(a.Chain, 3, "local", time.UnixMilli(1300), []byte(`{"height":"9"}`))
	add(x, 4, 1400)
	s := x.Snapshot()
	if len(s.Events) != 0 || len(s.Blocks) != 3 || s.Rejected != 1 || s.Gaps != 1 {
		t.Fatal(s)
	}
	for i := int64(5); i <= MaxBlocks+7; i++ {
		add(x, i, 2000+i, p)
	}
	s = x.Snapshot()
	if len(s.Events) != MaxEvents || len(s.Blocks) != MaxBlocks || s.Evicted == 0 {
		t.Fatal("bounds")
	}
	if _, err := New(a.Chain, []Route{{a, b}, {b, a}}); err == nil {
		t.Fatal("duplicate endpoint")
	}
}
func TestErrorAndTimeout(t *testing.T) {
	x, y := observer(t, a), observer(t, b)
	add(x, 1, 100, packet(Send, "1"), packet(Send, "2"))
	add(x, 2, 200, packet(Timeout, "1"))
	add(y, 3, 300, packet(Receive, "2"), strings.Replace(packet(WriteAck, "2"), "7b22726573756c74223a2241513d3d227d", "7b226572726f72223a2278227d", 1))
	add(x, 3, 400, packet(Acknowledge, "2"))
	d := Compare(a, b, x.Snapshot(), y.Snapshot(), time.UnixMilli(500), 0)
	if d.Timeouts != 1 || d.Errors != 1 || d.Received != 1 || d.Acknowledged != 1 || d.Latest.Status != "error_ack" {
		t.Fatal(d)
	}
}
