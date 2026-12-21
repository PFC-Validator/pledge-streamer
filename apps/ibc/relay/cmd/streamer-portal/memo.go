package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	cjson "github.com/cometbft/cometbft/libs/json"
	cm "github.com/cometbft/cometbft/types"
	txtypes "github.com/cosmos/cosmos-sdk/types/tx"
	channel "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
)

// The bridge reads only heights named by configured local race logs. It
// discards blocks immediately and caches only matched relay transaction memos.
type memoKey struct {
	height                           int64
	index                            int
	kind, signer, src, dst, sequence string
}
type memoResult struct {
	sample string
	value  string
	until  time.Time
}
type memoReader struct {
	onBlock              func()
	samples              bool
	chain, local, blocks string
	client, localClient  *http.Client
	mu                   sync.Mutex
	cache                map[memoKey]memoResult
}

func newMemoReader(b Bridge, c *http.Client) (*memoReader, error) {
	blocks := b.RPC
	if b.ExecutionRPC != "" {
		u, e := url.Parse(b.ExecutionRPC)
		if e != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return nil, errors.New("execution_rpc requires an explicit HTTPS node")
		}
		blocks = b.ExecutionRPC
	}
	if b.HistoricalSamples && b.ExecutionRPC == "" {
		return nil, errors.New("historical memo samples need a configured HTTPS execution_rpc")
	}
	return &memoReader{samples: b.HistoricalSamples, chain: b.Chain, local: b.RPC, blocks: blocks, client: c, cache: make(map[memoKey]memoResult)}, nil
}

func cleanMemo(s string) string {
	if len(s) > 256 || !utf8.ValidString(s) {
		return ""
	}
	for _, r := range s {
		if !unicode.IsPrint(r) {
			return ""
		}
	}
	return s
}

// Accept relay-only batches with an exact packet and signer match. In
// particular, neither MsgTransfer nor a memo inside packet data qualifies.
func relayMemo(tx []byte, k memoKey) string {
	text, _ := verifiedLabel(tx, k, "transfer", "transfer")
	return text
}

// Empty is a positive observation. Never expose nonempty mixed transaction
// memos, even when a matching receive is present.
func verifiedLabel(tx []byte, k memoKey, sp, dp string) (string, string) {
	if len(tx) > 1<<20 {
		return "", ""
	}
	var raw txtypes.TxRaw
	var body txtypes.TxBody
	if raw.Unmarshal(tx) != nil || body.Unmarshal(raw.BodyBytes) != nil || len(body.Messages) > 128 {
		return "", ""
	}
	mixed := false
	matches := 0
	for _, m := range body.Messages {
		if m == nil {
			return "", ""
		}
		var packet channel.Packet
		var kind, signer string
		switch m.TypeUrl {
		case "/ibc.core.client.v1.MsgUpdateClient":
			continue
		case "/ibc.core.channel.v1.MsgRecvPacket":
			var v channel.MsgRecvPacket
			if v.Unmarshal(m.Value) != nil {
				return "", ""
			}
			kind, packet, signer = "recv", v.Packet, v.Signer
		case "/ibc.core.channel.v1.MsgAcknowledgement":
			var v channel.MsgAcknowledgement
			if v.Unmarshal(m.Value) != nil {
				return "", ""
			}
			kind, packet, signer = "ack", v.Packet, v.Signer
		default:
			mixed = true
			continue
		}
		if kind == k.kind && signer == k.signer && packet.SourcePort == sp && packet.DestinationPort == dp && packet.SourceChannel == k.src && packet.DestinationChannel == k.dst && strconv.FormatUint(packet.Sequence, 10) == k.sequence {
			matches++
		}
	}
	if matches != 1 {
		return "", ""
	}
	if strings.TrimSpace(body.Memo) == "" {
		return "", "empty"
	}
	if mixed || cleanMemo(body.Memo) == "" {
		return "", "excluded"
	}
	return body.Memo, "verified"
}

func (m *memoReader) read(ctx context.Context, origin, method string, height int64, out any) bool {
	body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"%s","params":{"height":"%d"}}`, method, height)
	return m.request(ctx, origin, method, body, out)
}
func (m *memoReader) request(ctx context.Context, origin, method, body string, out any) bool {
	req, e := http.NewRequestWithContext(ctx, "POST", origin, bytes.NewBufferString(body))
	if e != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	client := m.client
	if method == "commit" && m.localClient != nil {
		client = m.localClient
	}
	res, e := client.Do(req)
	if e != nil {
		return false
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return false
	}
	const maxBytes = 8 << 20
	data, e := io.ReadAll(io.LimitReader(res.Body, maxBytes+1))
	var reply struct {
		Result json.RawMessage
		Error  json.RawMessage
	}
	return e == nil && len(data) <= maxBytes && json.Unmarshal(data, &reply) == nil && len(reply.Error) == 0 && cjson.Unmarshal(reply.Result, out) == nil
}

func (m *memoReader) transactions(ctx context.Context, h int64) (cm.Txs, bool) {
	var commit struct {
		Signed struct {
			Header cm.Header `json:"header"`
		} `json:"signed_header"`
	}
	local := m.read(ctx, m.local, "commit", h, &commit)
	if !local && !m.samples {
		return nil, false
	}
	header := commit.Signed.Header
	if local && (header.Height != h || header.ChainID != m.chain || len(header.DataHash) != 32 || len(header.Hash()) != 32) {
		return nil, false
	}
	var b struct {
		Block struct {
			Header cm.Header `json:"header"`
			Data   cm.Data   `json:"data"`
		} `json:"block"`
	}
	if m.onBlock != nil {
		m.onBlock()
	}
	if !m.read(ctx, m.blocks, "block", h, &b) {
		return nil, false
	}
	remote := b.Block.Header
	if remote.Height != h || remote.ChainID != m.chain || len(remote.DataHash) != 32 || !bytes.Equal(remote.DataHash, b.Block.Data.Txs.Hash()) {
		return nil, false
	}
	if local && !bytes.Equal(header.Hash(), remote.Hash()) {
		return nil, false
	}
	// The RPC's own data hash establishes internal consistency only. Without
	// the Streamer header these strings are examples, never software evidence.
	return b.Block.Data.Txs, local
}

func (m *memoReader) attach(ctx context.Context, in *raceInput) {
	for i := range in.Rows {
		in.Rows[i].Winner.Memo = ""
		in.Rows[i].Winner.Sample = ""
	}
	if !m.mu.TryLock() {
		return
	}
	defer m.mu.Unlock()
	now := time.Now()
	pending := map[int64]map[memoKey][]int{}
	var heights []int64
	for i, r := range in.Rows {
		w := r.Winner
		if w.Index == nil || *w.Index < 0 || w.Height <= 0 || w.Gap != "" || !addressPattern.MatchString(w.Signer) || !channelNumber.MatchString(r.Source.Channel) || !channelNumber.MatchString(r.Destination.Channel) || len(r.Sequence) > 20 {
			continue
		}
		if !(r.Kind == "recv" && r.Destination.Chain == m.chain || r.Kind == "ack" && r.Source.Chain == m.chain) {
			continue
		}
		k := memoKey{w.Height, *w.Index, r.Kind, w.Signer, r.Source.Channel, r.Destination.Channel, r.Sequence}
		if hit, ok := m.cache[k]; ok && now.Before(hit.until) {
			in.Rows[i].Winner.Memo = hit.value
			in.Rows[i].Winner.Sample = hit.sample
			continue
		}
		if pending[k.height] == nil {
			pending[k.height] = map[memoKey][]int{}
			heights = append(heights, k.height)
		}
		pending[k.height][k] = append(pending[k.height][k], i)
	}
	// Prefer new winners over history. Missing/pruned blocks never block
	// attribution of the signer, and will be retried on a later poll.
	sort.Slice(heights, func(i, j int) bool { return heights[i] > heights[j] })
	ctx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
	defer cancel()
	decodeBudget := 8 << 20
	for _, h := range heights[:min(len(heights), 4)] {
		if ctx.Err() != nil {
			break
		}
		txs, verified := m.transactions(ctx, h)
		until := now.Add(12 * time.Hour)
		if txs == nil || !verified {
			until = now.Add(10 * time.Minute)
		}
		for k, rows := range pending[h] {
			var memo string
			if k.index < len(txs) {
				decodeBudget -= len(txs[k.index])
				if decodeBudget < 0 || ctx.Err() != nil {
					return
				}
				memo = relayMemo(txs[k.index], k)
			}
			if len(m.cache) >= 8192 {
				for old := range m.cache {
					delete(m.cache, old)
					break
				}
			}
			var sample string
			if !verified {
				sample, memo = memo, ""
			}
			m.cache[k] = memoResult{value: memo, until: until, sample: sample}
			for _, i := range rows {
				in.Rows[i].Winner.Memo = memo
				in.Rows[i].Winner.Sample = sample
			}
		}
	}
}
