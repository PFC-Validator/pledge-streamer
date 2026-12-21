package ibc

import (
	"strings"
	"testing"
)

func TestContractPortHints(t *testing.T) {
	src, dst := a, b
	src.Port = "wasm.terra1e0mrzy8077druuu42vs0hu7ugguade0cj65dgtauyaw4gsl4kv0qtdf2au"
	dst.Port = "transfer"
	routes := []Route{{src, dst}}
	for _, chain := range []string{src.Chain, dst.Chain} {
		o, err := New(chain, routes)
		if err != nil {
			t.Fatal(err)
		}
		kind := Send
		if chain == dst.Chain {
			kind = WriteAck
		}
		raw := strings.Replace(packet(kind, "12"), "transfer", src.Port, 1)
		add(o, 1, 1000, packet(kind, "12"), raw, strings.Replace(raw, "transfer", src.Port, 1))
		got := o.Snapshot().Events
		if len(got) != 1 || got[0].Src != src || got[0].Dst != dst || kind == WriteAck && got[0].Ack != "unknown" {
			t.Fatalf("wrong contract hints: %+v", got)
		}
		legacy := observer(t, a)
		add(legacy, 1, 1000, raw)
		if len(legacy.Snapshot().Events) != 0 {
			t.Fatal("unconfigured contract accepted")
		}
		if err := legacy.Restore(o.Snapshot(), 1); err == nil {
			t.Fatal("restored a different route")
		}
	}
	if _, err := New(a.Chain, append(routes, Route{a, End{Chain: "gamma", Channel: "channel-1"}})); err == nil {
		t.Fatal("channel reused with another port")
	}
	for _, port := range []string{"wasm.", "wasm.*", "wasm.terra1fake", "ica", src.Port + "/path", "TRANSFER"} {
		src.Port = port
		if _, err := New(a.Chain, []Route{{src, dst}}); err == nil {
			t.Fatal("accepted", port)
		}
	}
}
