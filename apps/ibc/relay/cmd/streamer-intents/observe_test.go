package main

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"testing"
	"time"

	codectypes "github.com/cosmos/cosmos-sdk/codec/types"
	"github.com/cosmos/cosmos-sdk/types/tx"
	client "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	channel "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
)

func pair() (*monitor, message) {
	p := path{"alpha-main", "alpha-1", "channel-1", "beta-main", "beta-1", "channel-2"}
	q := channel.NewPacket([]byte("exact bytes"), 10, "transfer", p.Src, "transfer", p.Dst, client.NewHeight(1, 1000), 0)
	return &monitor{b: book{rows: map[string]*row{}}, config: config{Network: p.Destination, Chain: p.DstChain, Paths: []path{p}, Peers: map[string]string{p.Source: "alpha.local"}}}, message{path: p, Packet: q, Phase: "hint", Block: 100}
}
func TestBoundSource(t *testing.T) {
	s, m := pair()
	if err := s.validate(); err != nil {
		t.Fatal(err)
	}
	c := &x509.Certificate{DNSNames: []string{"alpha.local"}}
	tlsState := &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{c}}, PeerCertificates: []*x509.Certificate{c}}
	accept := func() bool { return s.accept(tlsState, m, time.Now()) }
	if !accept() || s.accept(nil, m, time.Now()) {
		t.Fatal("source authentication")
	}
	m.Packet.DestinationChannel = "channel-4"
	if accept() {
		t.Fatal("wrong destination")
	}
	m.Packet.DestinationChannel = m.Dst
	m.Source = "alpha-fork"
	if accept() {
		t.Fatal("wrong network")
	}
	m.Source = "alpha-main"
	m.Phase = "proof"
	if accept() {
		t.Fatal("missing proof")
	}
	m.Phase = "hint"
	c.DNSNames = []string{"other.local"}
	if accept() {
		t.Fatal("unrelated certificate")
	}
}
func TestLateAndDuplicate(t *testing.T) {
	s, m := pair()
	v := channel.MsgRecvPacket{Packet: m.Packet}
	val, _ := v.Marshal()
	msg := &codectypes.Any{TypeUrl: "/ibc.core.channel.v1.MsgRecvPacket", Value: val}
	body, _ := (&tx.TxBody{Messages: []*codectypes.Any{msg, msg}}).Marshal()
	b, _ := (&tx.TxRaw{BodyBytes: body}).Marshal()
	at := time.Now().UTC().Add(-3 * time.Second)
	s.admission(arrival{At: at, Tx: b, Hash: fmt.Sprintf("%X", sha256.Sum256(b))})
	s.b.record(m, at.Add(time.Second), "")
	m.Phase = "proof"
	s.b.record(m, at.Add(2*time.Second), "")
	if len(s.b.rows) != 1 {
		t.Fatal("wrong batch correlation")
	}
	for _, r := range s.b.rows {
		if r.Committed != nil || r.Entry != nil || r.Lead == nil || *r.Lead >= 0 || *r.HintLead != -1000000 {
			t.Fatal("inferred or lost timestamps")
		}
	}
	m.Packet.Data = []byte("different")
	s.b.record(m, at, "")
	if len(s.b.rows) != 2 {
		t.Fatal("mixed packets")
	}
}

func TestEntryIsIndependent(t *testing.T) {
	s, m := pair()
	now := time.Now().UTC()
	s.b.record(m, now, "")
	s.b.record(message{path: m.path, Packet: m.Packet, Phase: "entry"}, now.Add(time.Second), "rejected")
	s.b.record(message{path: m.path, Packet: m.Packet, Phase: "entry"}, now.Add(2*time.Second), "accepted")
	for _, r := range s.b.rows {
		if r.EntryHash != "rejected" || r.Admitted != nil || r.EntryLead != nil {
			t.Fatal("entry is not admission")
		}
	}
	m.Phase = "admission"
	s.b.record(m, now.Add(3*time.Second), "accepted")
	m.Phase = "proof"
	s.b.record(m, now, "")
	for _, r := range s.b.rows {
		if *r.Lead-*r.EntryLead != 2000000 || r.AdmissionHash != "accepted" {
			t.Fatal("mixed timing")
		}
	}
}
