package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay"
	cmthttp "github.com/cometbft/cometbft/rpc/client/http"
	core "github.com/cometbft/cometbft/rpc/core/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	"github.com/cosmos/cosmos-sdk/types/bech32"
	"github.com/cosmos/gogoproto/proto"
	client "github.com/cosmos/ibc-go/v8/modules/core/02-client/types"
)

// RecoveryNode is server-only configuration. A browser can select a configured
// packet path, never a proof backend, transaction body or signing service.
type RecoveryNode struct {
	RPC      string `json:"rpc"`
	TLS      string `json:"tls,omitempty"`
	Prefix   string `json:"prefix"`
	Previous bool   `json:"previous,omitempty"`
}
type recoveryRequest struct {
	Action     string `json:"action"`
	Src        string `json:"src"`
	Dst        string `json:"dst"`
	SrcChannel string `json:"src_channel"`
	DstChannel string `json:"dst_channel"`
	Sequence   string `json:"sequence"`
	Height     string `json:"height"`
	Signer     string `json:"signer"`
}
type recoveryMsg struct {
	TypeURL string `json:"typeUrl"`
	Value   []byte `json:"value"`
}
type recoveryResult struct {
	recoveryRequest
	Chain    string        `json:"chain_id"`
	Messages []recoveryMsg `json:"messages"`
	Updates  int           `json:"updates"`
	ClientID string        `json:"client_id,omitempty"`
}
type recovery struct {
	sources map[string]relay.Source
	nodes   map[string]RecoveryNode
	allowed map[ibc.Route]bool
	slots   chan struct{}
}

func newRecovery(nodes map[string]RecoveryNode, routes []ibc.Route) (http.Handler, error) {
	h := &recovery{map[string]relay.Source{}, nodes, map[ibc.Route]bool{}, make(chan struct{}, 4)}
	for _, r := range routes {
		if r.A.Chain == r.B.Chain {
			return nil, errors.New("recovery requires distinct chains")
		}
		h.allowed[r] = true
		h.allowed[ibc.Route{A: r.B, B: r.A}] = true
	}
	for chain, node := range nodes {
		u, err := url.Parse(node.RPC)
		if err != nil || u.Hostname() == "" || u.Port() == "" || u.User != nil || node.RPC != u.Scheme+"://"+u.Host || node.Prefix == "" {
			return nil, errors.New("invalid recovery profile")
		}
		if node.TLS != "" && u.Scheme != "https" || node.TLS == "" && (u.Scheme != "http" || !net.ParseIP(u.Hostname()).IsLoopback()) {
			return nil, errors.New("recovery requires loopback HTTP or a dedicated mTLS peer")
		}
		c, err := feedClient(Feed{TLS: node.TLS})
		if err != nil {
			return nil, err
		}
		c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		rpc, err := cmthttp.NewWithClient(node.RPC, "/websocket", c)
		if err != nil {
			return nil, err
		}
		h.sources[chain] = rpc
	}
	return h, nil
}

// A verified external reader exposes state at H-1 under its last header H.
// Apply this only to local target reads, preserving peer proof heights.
type previousTarget struct{ relay.Source }

func (n previousTarget) Commit(ctx context.Context, height *int64) (*core.ResultCommit, error) {
	if height != nil {
		return n.Source.Commit(ctx, height)
	}
	head, err := n.Source.Commit(ctx, nil)
	if err != nil {
		return nil, err
	}
	if head == nil || head.Header == nil || head.Height < 3 {
		return nil, errors.New("missing verified tip")
	}
	prev := head.Height - 1
	return n.Source.Commit(ctx, &prev)
}

func (h *recovery) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	fail := func(status int, s string) {
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": s})
	}
	if r.Method != "POST" {
		w.Header().Set("Allow", "POST")
		fail(405, "Use POST to prepare recovery.")
		return
	}
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		fail(415, "Expected JSON.")
		return
	}
	var req recoveryRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2048))
	dec.DisallowUnknownFields()
	if dec.Decode(&req) != nil || dec.Decode(&struct{}{}) != io.EOF {
		fail(400, "Invalid recovery request.")
		return
	}
	hint := ibc.Event{Src: ibc.End{Chain: req.Src, Channel: req.SrcChannel}, Dst: ibc.End{Chain: req.Dst, Channel: req.DstChannel}, Sequence: req.Sequence, Kind: ibc.Send}
	seq, e := strconv.ParseUint(req.Sequence, 10, 64)
	height, f := strconv.ParseInt(req.Height, 10, 64)
	if e != nil || seq == 0 || strconv.FormatUint(seq, 10) != req.Sequence || f != nil || height <= 0 || strconv.FormatInt(height, 10) != req.Height || !h.allowed[ibc.Route{A: hint.Src, B: hint.Dst}] {
		fail(400, "Choose a configured path, positive sequence and event height.")
		return
	}
	hint.Height = height
	here, there := hint.Src, hint.Dst
	switch req.Action {
	case "recv":
		here, there = there, here
	case "ack":
		hint.Kind = ibc.WriteAck
	case "timeout":
	default:
		fail(400, "Unknown packet action.")
		return
	}
	local, peer := h.sources[here.Chain], h.sources[there.Chain]
	if local == nil || peer == nil {
		fail(503, "Recovery readers are unavailable for this path.")
		return
	}
	node := h.nodes[here.Chain]
	prefix, addr, err := bech32.DecodeAndConvert(req.Signer)
	if err != nil || prefix != node.Prefix || len(addr) != 20 {
		fail(400, "Connect a wallet on the execution chain.")
		return
	}
	if node.Previous {
		local = previousTarget{local}
	}
	select {
	case h.slots <- struct{}{}:
		defer func() { <-h.slots }()
	default:
		fail(429, "Recovery is busy. Retry shortly.")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
	defer cancel()
	msgs, err := relay.Prepare(ctx, local, peer, here, there, relay.Job{Kind: req.Action, Hint: hint}, req.Signer)
	switch {
	case errors.Is(err, relay.ErrDone):
		fail(409, "Packet is settled or ineligible for this action.")
		return
	case errors.Is(err, relay.ErrWait):
		fail(409, "Waiting for the next header or a verified timeout.")
		return
	case err != nil:
		fail(422, "Could not verify packet eligibility. Check event height, reader history and client status.")
		return
	}
	result, err := recoveryWire(req, here.Chain, msgs)
	if err != nil {
		fail(422, "Unable to prepare a wallet transaction.")
		return
	}
	_ = json.NewEncoder(w).Encode(result)
}

func recoveryWire(req recoveryRequest, chain string, msgs []sdk.Msg) (recoveryResult, error) {
	var out recoveryResult
	deny := errors.New("invalid recovery messages")
	if len(msgs) == 0 || len(msgs) > 32 {
		return out, deny
	}
	out = recoveryResult{recoveryRequest: req, Chain: chain, Updates: len(msgs) - 1}
	total := 0
	for i, m := range msgs {
		if i < out.Updates {
			u, ok := m.(*client.MsgUpdateClient)
			if !ok || u.Signer != req.Signer || u.ClientId == "" || i > 0 && out.ClientID != u.ClientId {
				return out, deny
			}
			out.ClientID = u.ClientId
		} else {
			name := map[string]string{"recv": "MsgRecvPacket", "ack": "MsgAcknowledgement", "timeout": "MsgTimeout"}[req.Action]
			if name == "" || sdk.MsgTypeURL(m) != "/ibc.core.channel.v1."+name {
				return out, deny
			}
		}
		b, e := proto.Marshal(m)
		total += len(b)
		if e != nil || total > 1<<20 {
			return out, deny
		}
		out.Messages = append(out.Messages, recoveryMsg{sdk.MsgTypeURL(m), b})
	}
	return out, nil
}
