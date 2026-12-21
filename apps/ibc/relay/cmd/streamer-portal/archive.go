package main

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	abci "github.com/cometbft/cometbft/abci/types"
	cm "github.com/cometbft/cometbft/types"
	sdk "github.com/cosmos/cosmos-sdk/types"
	txtypes "github.com/cosmos/cosmos-sdk/types/tx"
	channel "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
)

// A public RPC can locate a block, but cannot choose the fork. Walk backwards
// from a verified reader header, checking every link including page boundaries.
type headerPage struct {
	Metas []struct {
		Header cm.Header `json:"header"`
	} `json:"block_metas"`
}

func (page headerPage) valid(next cm.Header, count int) bool {
	if count < 1 || count > 20 || len(page.Metas) != count {
		return false
	}
	for _, meta := range page.Metas {
		h := meta.Header
		if h.ChainID != next.ChainID || h.Height != next.Height-1 || !h.Time.Before(next.Time) || len(next.LastBlockID.Hash) != 32 || !bytes.Equal(h.Hash(), next.LastBlockID.Hash) {
			return false
		}
		next = h
	}
	return true
}

type archivePlan struct {
	tip, oldest     int64
	heights, clocks map[int64][]memoTarget
}

func (a *Analytics) archivePlan(chain string, now int64) archivePlan {
	a.mu.RLock()
	defer a.mu.RUnlock()
	h := a.health[chain]
	if h.Status != "fresh" || now-h.Seen > 30000 || h.Mode != "verified external" {
		return archivePlan{}
	}
	p := archivePlan{h.Height, now, map[int64][]memoTarget{}, map[int64][]memoTarget{}}
	a.visitLegsLocked(chain, func(path discoveredPath, passive bool, seq, kind string, at, height int64, signer, text, evidence string, pos int) {
		if at <= now-retentionMS || at > now || signer == "!" || (signer != "" && (text != "" || evidence != "")) || (height > 0 && h.Height-height < ibc.MaxBlocks) {
			return
		}
		k := legKey{kind, path.SourcePort, path.SourceChannel, path.DestinationPort, path.DestinationChannel, seq}
		target := memoTarget{path, passive, k, signer, pos}
		if height > 0 {
			p.heights[height] = append(p.heights[height], target)
		} else if passive {
			p.clocks[at] = append(p.clocks[at], target)
		} else {
			return
		}
		p.oldest = min(p.oldest, at)
	})
	return p
}

type archiveJob struct {
	header        cm.Header
	next          cm.Header
	known, legacy []memoTarget
}

type archiveHit struct {
	signer   string
	position int
}

// ABCI event attributes are not committed. Authenticate the signed message
// bytes at H and the deterministic result at H+1 instead. A successful tx
// may contain a NOOP for an already relayed packet. Require per-message SUCCESS.
func (j archiveJob) hits(txs cm.Txs, results []*abci.ExecTxResult) (map[legKey]archiveHit, bool) {
	if len(txs) != len(results) || !bytes.Equal(j.header.DataHash, txs.Hash()) {
		return nil, false
	}
	for _, r := range results {
		if r == nil {
			return nil, false
		}
	}
	if !bytes.Equal(j.next.LastResultsHash, cm.NewResults(results).Hash()) {
		return nil, false
	}
	hits := map[legKey]archiveHit{}
	for i, r := range results {
		if r.Code != 0 || len(txs[i]) > 1<<20 {
			continue
		}
		var raw txtypes.TxRaw
		var body txtypes.TxBody
		var data sdk.TxMsgData
		if raw.Unmarshal(txs[i]) != nil || body.Unmarshal(raw.BodyBytes) != nil || len(body.Messages) > 128 || data.Unmarshal(r.Data) != nil || len(data.MsgResponses) != len(body.Messages) {
			continue
		}
		for n, m := range body.Messages {
			resp := data.MsgResponses[n]
			if m == nil || resp == nil || resp.TypeUrl != m.TypeUrl+"Response" {
				continue
			}
			var kind, signer string
			var p channel.Packet
			switch m.TypeUrl {
			case "/ibc.core.channel.v1.MsgRecvPacket":
				var msg channel.MsgRecvPacket
				var res channel.MsgRecvPacketResponse
				if msg.Unmarshal(m.Value) != nil || res.Unmarshal(resp.Value) != nil || res.Result != channel.SUCCESS {
					continue
				}
				kind, signer, p = ibc.Receive, msg.Signer, msg.Packet
			case "/ibc.core.channel.v1.MsgAcknowledgement":
				var msg channel.MsgAcknowledgement
				var res channel.MsgAcknowledgementResponse
				if msg.Unmarshal(m.Value) != nil || res.Unmarshal(resp.Value) != nil || res.Result != channel.SUCCESS {
					continue
				}
				kind, signer, p = ibc.Acknowledge, msg.Signer, msg.Packet
			default:
				continue
			}
			k := legKey{kind, p.SourcePort, p.SourceChannel, p.DestinationPort, p.DestinationChannel, strconv.FormatUint(p.Sequence, 10)}
			if _, duplicate := hits[k]; duplicate || !addressPattern.MatchString(signer) {
				hits[k] = archiveHit{}
				continue
			}
			hits[k] = archiveHit{signer, i + 1}
		}
	}
	return hits, true
}

func (a *Analytics) applyArchive(j archiveJob, txs cm.Txs, results []*abci.ExecTxResult) (int, int, bool) {
	hits, ok := j.hits(txs, results)
	if !ok {
		return 0, 0, false
	}
	h := j.header.Height
	credited, labels := 0, 0
	budget := 8 << 20
	apply := func(targets []memoTarget, at int64) {
		for _, t := range targets {
			k := t.leg
			hit := hits[k]
			if hit.signer == "" || (t.signer != "" && hit.signer != t.signer) || (t.position != 0 && t.position != hit.position) {
				continue
			}
			if t.signer == "" {
				credited += a.creditIndexed(j.header.ChainID, h, map[legKey]string{k: hit.signer}, at, map[legKey]int{k: hit.position})
			}
			t.signer = hit.signer
			tx := txs[hit.position-1]
			budget -= len(tx)
			if budget < 0 {
				continue
			}
			kind := "recv"
			if k.Kind == ibc.Acknowledge {
				kind = "ack"
			}
			text, state := verifiedLabel(tx, memoKey{h, hit.position - 1, kind, t.signer, k.SC, k.DC, k.Sequence}, k.SP, k.DP)
			if state != "" && a.storeLabel(h, t, text, state) {
				labels++
			}
		}
	}
	apply(j.known, 0)
	apply(j.legacy, j.next.Time.UnixMilli())
	return credited, labels, true
}

func (a *Analytics) readArchive(ctx context.Context, m *memoReader, j archiveJob) (int, int, bool) {
	var b struct {
		Block struct {
			Data cm.Data `json:"data"`
		} `json:"block"`
	}
	var res struct {
		Height int64                `json:"height"`
		Txs    []*abci.ExecTxResult `json:"txs_results"`
	}
	h := j.header.Height
	if !m.read(ctx, m.blocks, "block", h, &b) || !m.read(ctx, m.blocks, "block_results", h, &res) || res.Height != h {
		return 0, 0, false
	}
	return a.applyArchive(j, b.Block.Data.Txs, res.Txs)
}

func (a *Analytics) archiveCount(chain string, update func(*memoTotals)) {
	a.mu.Lock()
	defer a.mu.Unlock()
	s := a.memoStats[chain]
	update(&s)
	a.memoStats[chain] = s
}

func (a *Analytics) walkArchive(ctx context.Context, m *memoReader, p archivePlan) {
	var root struct {
		Signed struct {
			Header cm.Header `json:"header"`
		} `json:"signed_header"`
	}
	a.archiveCount(m.chain, func(s *memoTotals) { s.ArchiveAnchors++ })
	if !m.read(ctx, m.local, "commit", p.tip, &root) || root.Signed.Header.Height != p.tip || root.Signed.Header.ChainID != m.chain {
		log.Printf("archive %s no verified anchor at %d", m.chain, p.tip)
		return
	}
	next := root.Signed.Header
	// Keep historical work separate from live polling. A short queue bounds
	// memory and backpressure. Never fetch every block body in a range.
	jobs := make(chan archiveJob, 8)
	var workers sync.WaitGroup
	var mu sync.Mutex
	processed, failed, credits, labels, pages := 0, 0, 0, 0, 0
	tick := time.NewTicker(350 * time.Millisecond)
	defer tick.Stop()
	for range 2 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for job := range jobs {
				var n, l int
				for attempt := 0; attempt < 3; attempt++ {
					if attempt > 0 {
						select {
						case <-ctx.Done():
							return
						case <-time.After(time.Second << attempt):
						}
					}
					var ok bool
					select {
					case <-ctx.Done():
						return
					case <-tick.C:
					}
					select {
					case <-ctx.Done():
						return
					case a.memoSlots <- struct{}{}:
					}
					n, l, ok = a.readArchive(ctx, m, job)
					<-a.memoSlots
					a.archiveCount(m.chain, func(s *memoTotals) {
						s.ArchiveBlocks++
						if !ok {
							s.ArchiveFailures++
						}
						s.ArchiveSigners += int64(n)
						s.ArchiveLabels += int64(l)
					})
					if ok {
						break
					}
				}
				mu.Lock()
				processed++
				credits += n
				labels += l
				if n+l == 0 {
					failed++
				}
				if processed%100 == 0 {
					log.Printf("archive %s blocks=%d unmatched=%d credited=%d labels=%d", m.chain, processed, failed, credits, labels)
				}
				mu.Unlock()
			}
		}()
	}
	defer func() {
		close(jobs)
		workers.Wait()
		log.Printf("archive %s anchor=%d through=%d pages=%d blocks=%d unmatched=%d credited=%d labels=%d", m.chain, p.tip, next.Height, pages, processed, failed, credits, labels)
	}()
	pager := time.NewTicker(250 * time.Millisecond)
	defer pager.Stop()
	for pages < 6000 && next.Height > 1 && next.Time.UnixMilli() >= p.oldest {
		count := min(20, next.Height-1)
		body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"blockchain","params":{"minHeight":"%d","maxHeight":"%d"}}`, next.Height-count, next.Height-1)
		var page headerPage
		for attempt := 0; ; attempt++ {
			select {
			case <-ctx.Done():
				return
			case <-pager.C:
			}
			a.archiveCount(m.chain, func(s *memoTotals) { s.ArchivePages++ })
			page = headerPage{}
			if m.request(ctx, m.blocks, "blockchain", body, &page) && page.valid(next, int(count)) {
				break
			}
			if attempt >= 4 {
				log.Printf("archive %s missing or invalid page below %d", m.chain, next.Height)
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second << attempt):
			}
		}
		pages++
		for _, meta := range page.Metas {
			h := meta.Header
			j := archiveJob{h, next, p.heights[h.Height], p.clocks[next.Time.UnixMilli()]}
			if len(j.known)+len(j.legacy) > 0 {
				select {
				case <-ctx.Done():
					return
				case jobs <- j:
				}
			}
			next = h
		}
	}
}

func (a *Analytics) recoverArchive(ctx context.Context, f Feed) {
	public, _ := feedClient(Feed{})
	defer public.CloseIdleConnections()
	m := &memoReader{chain: f.Chain, local: strings.TrimSuffix(f.Observations, "/ibc/observations"), localClient: a.clients[f.Chain], blocks: f.MemoRPC, client: public}
	delay := 5 * time.Second
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		p := a.archivePlan(f.Chain, time.Now().UnixMilli())
		if p.tip == 0 {
			continue
		}
		delay = 30 * time.Minute
		if len(p.heights)+len(p.clocks) == 0 {
			continue
		}
		log.Printf("archive %s heights=%d clocks=%d", m.chain, len(p.heights), len(p.clocks))
		a.walkArchive(ctx, m, p)
	}
}
