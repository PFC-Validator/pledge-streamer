package ibc

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestDiscoveryCursorAndIsolation(t *testing.T) {
	o := observer(t, a)
	unknown := strings.Replace(packet(Send, "32"), "channel-1", "channel-515", 1)
	ica := strings.NewReplacer("transfer", "icacontroller-cosmos1xyz", "channel-9", "channel-67").Replace(packet(Receive, "8"))
	ica = strings.Replace(ica, `"packet_dst_port","value":"icacontroller-cosmos1xyz"`, `"packet_dst_port","value":"icahost"`, 1)
	add(o, 10, 1010, packet(Send, "1"), unknown)
	add(o, 11, 1020, ica)
	add(o, 11, 1021, ica)
	add(o, 13, 1022)
	s := o.Snapshot()
	if len(s.Events) != 1 || s.Events[0].Sequence != "1" {
		t.Fatal(s)
	}
	d := o.Discovery(0)
	if d.Height != 13 || d.Chain != a.Chain || d.Seen != 1022 || d.Gaps != 1 || len(d.Events) != 2 || d.Events[0].SrcChannel != "channel-515" || d.Events[1].DstPort != "icahost" {
		t.Fatal(d)
	}
	d.Events[1].Kind = "changed"
	m := http.NewServeMux()
	o.Register(m)
	req := func(path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		m.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		return w
	}
	w := req("/ibc/discovery?after=10")
	if w.Code != 200 || strings.Contains(w.Body.String(), "PRIVATE") || strings.Contains(w.Body.String(), "packet_ack") ||
		json.Unmarshal(w.Body.Bytes(), &d) != nil || len(d.Events) != 1 || d.Events[0].Kind != Receive || d.Events[0].Height != 11 {
		t.Fatal(w.Body.String())
	}
	if w := req("/ibc/observations"); w.Code != 200 || strings.Contains(w.Body.String(), "channel-515") || strings.Contains(w.Body.String(), "icahost") {
		t.Fatal(w.Body.String())
	}
	if req("/ibc/discovery?after=-1").Code != 400 || req("/ibc/discovery?after=foo").Code != 400 {
		t.Fatal("accepted invalid cursor")
	}
	if d := o.Discovery(11); len(d.Events) != 0 || d.Height != 13 {
		t.Fatal(d)
	}
}

func TestDiscoveryUnpairedAndInvalid(t *testing.T) {
	for _, source := range []string{"local", "rpc", "stream"} {
		o, err := NewUnpaired("injective-1")
		if err != nil {
			t.Fatal(err)
		}
		p := packet(Timeout, "6")
		list := strings.Join([]string{strings.Replace(p, "transfer", "bad/port", 1), strings.Replace(p, "channel-1", "channel-01", 1), packet(Send, "0"), packet("arbitrary", "1")}, ",")
		raw := `{"height":"42","txs_results":[{"code":3,"events":[` + p + `]},{"code":0,"events":[` + list + `]}],"finalize_block_events":[` + p + `]}`
		o.Observe("injective-1", 42, source, time.UnixMilli(400), []byte(raw))
		if d := o.Discovery(0); len(d.Events) != 1 || d.Events[0].Kind != Timeout || len(o.Snapshot().Events) != 0 {
			t.Fatalf("%s %+v", source, d)
		}
		if err := o.Restore(o.Snapshot(), 42); err != nil {
			t.Fatal(err)
		}
		if d := o.Discovery(0); d.DroppedThrough != 42 || len(d.Events) != 0 {
			t.Fatal(d)
		}
	}
}

func TestDiscoveryOverflowNeverDisplacesActivePackets(t *testing.T) {
	o := observer(t, a)
	list := []string{}
	for i := 1; i <= MaxDiscoveryEvents+3; i++ {
		list = append(list, strings.Replace(packet(Acknowledge, strconv.Itoa(i)), "channel-9", "channel-39", 1))
	}
	add(o, 1, 1, append(list, packet(Send, "7"))...)
	add(o, 2, 2, list[0])
	if s := o.Snapshot(); s.Rejected != 0 || len(s.Events) != 1 || s.Events[0].Sequence != "7" {
		t.Fatal(s)
	}
	if d := o.Discovery(0); d.Evicted != 4 || d.DroppedThrough != 1 || len(d.Events) != MaxDiscoveryEvents || d.Events[0].Sequence != "2" {
		t.Fatal("wrong discovery bounds")
	}
	for i := int64(3); i <= MaxBlocks+2; i++ {
		add(o, i, i)
	}
	if d := o.Discovery(0); d.DroppedThrough != 2 || len(d.Events) != 0 {
		t.Fatal("expired events")
	}
}
