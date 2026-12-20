package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/proof"
	abci "github.com/cometbft/cometbft/abci/types"
	core "github.com/cometbft/cometbft/rpc/core/types"
	"github.com/cosmos/cosmos-sdk/types/tx"
	client "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
	channel "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
)

type arrival struct {
	Sequence uint64    `json:"sequence"`
	At       time.Time `json:"observed_at"`
	Dropped  uint64    `json:"ingress_dropped"`
	Tx       []byte    `json:"tx"`
	Hash     string    `json:"hash"`
}

func (s *monitor) admission(a arrival) {
	const recv = "/ibc.core.channel.v1.MsgRecvPacket"
	if !bytes.Contains(a.Tx, []byte(recv)) || len(a.Tx) > 1<<20 || a.At.IsZero() || a.Hash != fmt.Sprintf("%X", sha256.Sum256(a.Tx)) {
		return
	}
	var raw tx.TxRaw
	var body tx.TxBody
	if raw.Unmarshal(a.Tx) != nil || body.Unmarshal(raw.BodyBytes) != nil {
		return
	}
	for _, msg := range body.Messages {
		if msg == nil || msg.TypeUrl != recv {
			continue
		}
		var v channel.MsgRecvPacket
		if v.Unmarshal(msg.Value) != nil {
			continue
		}
		if p, ok := s.route(v.Packet, false); ok {
			s.b.record(message{path: p, Phase: "admission", Packet: v.Packet}, a.At, a.Hash)
		}
	}
}
func (s *monitor) gap() {
	s.b.Lock()
	defer s.b.Unlock()
	s.b.Gaps++
	s.b.gapAt = time.Now()
	for _, r := range s.b.rows {
		if r.Admitted == nil || r.Received == nil {
			r.Gap = true
		}
	}
}
func (s *monitor) admissions() {
	cli := &http.Client{Transport: &http.Transport{ResponseHeaderTimeout: 4 * time.Second}}
	for {
		resp, err := cli.Get(s.Admissions + "/mempool/subscribe")
		if err == nil {
			if resp.StatusCode == 200 {
				s.b.Lock()
				s.b.Connected = true
				s.b.Unlock()
				d := json.NewDecoder(resp.Body)
				var prev arrival
				for {
					var a arrival
					if d.Decode(&a) != nil {
						break
					}
					if prev.Sequence != 0 && (a.Sequence != prev.Sequence+1 || a.Dropped != prev.Dropped) {
						s.gap()
					}
					s.admission(a)
					prev = a
				}
			}
			resp.Body.Close()
		}
		s.b.Lock()
		s.b.Connected = false
		s.b.Unlock()
		s.gap()
		time.Sleep(2 * time.Second)
	}
}
func (s *monitor) scan(b *core.ResultBlockResults, at time.Time) []message {
	var sends []message
	visit := func(events []abci.Event) {
		for _, e := range events {
			send := e.Type == ibc.Send || e.Type == ibc.Acknowledge
			if !send && e.Type != ibc.Receive && e.Type != ibc.WriteAck {
				continue
			}
			var src, dst, seq string
			for _, a := range e.Attributes {
				switch a.Key {
				case "packet_src_channel":
					src = a.Value
				case "packet_dst_channel":
					dst = a.Value
				case "packet_sequence":
					seq = a.Value
				}
			}
			for _, p := range s.Paths {
				if send != (p.Source == s.Network) || src != p.Src || dst != p.Dst {
					continue
				}
				event := ibc.Event{Kind: e.Type, Src: ibc.End{Chain: p.SrcChain, Channel: src}, Dst: ibc.End{Chain: p.DstChain, Channel: dst}, Sequence: seq, Height: b.Height}
				q, err := relay.ExtractPacket(b, event)
				if err != nil && e.Type == ibc.Acknowledge {
					var ok bool
					q, ok = s.lookupAck(e, p, at)
					if !ok {
						s.b.Lock()
						s.b.UnmatchedACK++
						s.b.Unlock()
						continue
					}
					err = nil
				}
				if err != nil {
					s.b.Lock()
					s.b.BlockGaps++
					s.b.Unlock()
					continue
				}
				m := message{path: p, Block: b.Height, Phase: e.Type, Packet: q}
				switch e.Type {
				case ibc.Send:
					s.remember(q, at)
					m.Phase = "hint"
					sends = append(sends, m)
					s.enqueue(m)
				case ibc.Acknowledge:
					s.enqueue(m)
				default:
					s.b.record(m, at, "")
				}
			}
		}
	}
	for _, t := range b.TxsResults {
		if t != nil && t.Code == 0 {
			visit(t.Events)
		}
	}
	visit(b.FinalizeBlockEvents)
	return sends
}
func (s *monitor) prove(ctx context.Context, m message, h *core.ResultCommit) {
	height := client.NewHeight(client.ParseChainID(s.Chain), uint64(h.Height))
	for i := 0; i < 3; i++ {
		if i > 0 {
			time.Sleep(time.Duration(i) * 150 * time.Millisecond)
		}
		result, err := proof.Build(ctx, s.rpc, "recv", m.Packet, nil, height, h.AppHash, "observe")
		if err == nil {
			m.Phase = "proof"
			m.evidence = evidence{Height: h.Height, Root: h.AppHash, Proof: result.(*channel.MsgRecvPacket).ProofCommitment, HeaderTime: &h.Time}
			s.enqueue(m)
			return
		}
	}
	log.Printf("proof unavailable height=%d sequence=%d", h.Height, m.Packet.Sequence)
	s.b.Lock()
	s.b.ProofErrors++
	s.b.Unlock()
}
func (s *monitor) follow(ctx context.Context) {
	var last int64
	var pending []message
	jobs := make(chan func(), 64)
	for range 3 {
		go func() {
			for f := range jobs {
				f()
			}
		}()
	}
	// Never load historical blocks on startup. External readers require H+1
	// before returning H. An embedded reader can deliver the hint at H.
	// Poll faster only while a newly observed send is waiting on H+1.
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	fast := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if fast && len(pending) == 0 {
			ticker.Reset(200 * time.Millisecond)
			fast = false
		}
		tip, err := s.rpc.Commit(ctx, nil)
		if err != nil || tip == nil || tip.Header == nil || tip.ChainID != s.Chain || !fresh(tip.Time, time.Now()) {
			continue
		}
		s.b.Lock()
		if tip.Height > s.b.Height {
			s.b.Height = tip.Height
			s.b.Updated = time.Now().UTC()
		}
		s.b.Unlock()
		end := tip.Height
		if s.External {
			end--
		}
		if last == 0 {
			last = end - 1
		}
		if end-last > 6 {
			s.b.Lock()
			s.b.BlockGaps += uint64(end - last - 1)
			s.b.Unlock()
			pending = nil
			last = end - 1
		}
		for last < end {
			n := last + 1
			b, e := s.rpc.BlockResults(ctx, &n)
			if e != nil || b == nil || b.Height != n {
				break
			}
			pending = append(pending, s.scan(b, time.Now().UTC())...)
			if !fast && len(pending) > 0 && pending[0].Block == tip.Height {
				ticker.Reset(50 * time.Millisecond)
				fast = true
			}
			last = n
			s.b.Lock()
			s.b.Results = n
			s.b.Unlock()
		}
		for len(pending) > 0 && pending[0].Block < tip.Height {
			m := pending[0]
			pending = pending[1:]
			h := tip
			if next := m.Block + 1; next != tip.Height {
				h, err = s.rpc.Commit(ctx, &next)
			}
			if err != nil || h == nil || h.Header == nil || h.Height != m.Block+1 || h.ChainID != s.Chain || !fresh(h.Time, time.Now()) {
				s.b.Lock()
				s.b.ProofErrors++
				s.b.Unlock()
				continue
			}
			select {
			case jobs <- func() { s.prove(ctx, m, h) }:
			default:
				s.b.Lock()
				s.b.ProofErrors++
				s.b.Unlock()
			}
		}

	}
}
