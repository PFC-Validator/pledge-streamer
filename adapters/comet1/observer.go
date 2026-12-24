package main

import (
	"context"
	"log"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/PFC-Validator/pledge-streamer/votes"
	c "github.com/cometbft/cometbft/api/cometbft/consensus/v1"
	"github.com/cometbft/cometbft/crypto/ed25519"
	"github.com/cometbft/cometbft/p2p"
	"github.com/cometbft/cometbft/types"
)

type sample struct {
	vote *types.Vote
	seen time.Time
	peer p2p.ID
}
type head struct {
	height int64
	at     time.Time
	index  votes.Index[p2p.ID]
	names  votes.Names
}

type observer struct {
	*p2p.BaseReactor
	node                                         node
	slug                                         string
	book                                         votes.Book[p2p.ID]
	tip                                          atomic.Pointer[head]
	queue                                        chan sample
	dials, sessions, rejected, verified, dropped atomic.Uint64
}

func (o *observer) GetChannels() []*p2p.ChannelDescriptor {
	var ds []*p2p.ChannelDescriptor
	for _, id := range []byte{0x20, 0x22, 0x23} {
		ds = append(ds, &p2p.ChannelDescriptor{ID: id, Priority: 6, SendQueueCapacity: 16, RecvMessageCapacity: 1048576, MessageType: &c.Message{}})
	}
	return ds
}

// NewRoundStep tells the remote reactor which round to gossip. We never
// send votes, transactions, block parts, or a claim to hold any votes.
func (o *observer) Receive(e p2p.Envelope) {
	now := time.Now().UTC()
	t := o.tip.Load()
	if t == nil || now.Sub(t.at) > 4*time.Second {
		return
	}
	switch m := e.Message.(type) {
	case *c.NewRoundStep:
		if e.ChannelID != 0x20 || m.Height < t.height || m.Height > t.height+4 || m.Round < 0 || m.Round > 10000 || m.LastCommitRound < -1 {
			return
		}
		const key = "observer.round"
		if prev, ok := e.Src.Get(key).(*c.NewRoundStep); ok && (m.Height < prev.Height || m.Height == prev.Height && m.Round <= prev.Round) {
			return
		}
		step := &c.NewRoundStep{Height: m.Height, Round: m.Round, Step: 2, LastCommitRound: m.LastCommitRound}
		if e.Src.TrySend(p2p.Envelope{ChannelID: 0x20, Message: step}) {
			e.Src.Set(key, step)
		}
	case *c.Vote:
		if e.ChannelID != 0x22 || m.Vote == nil || m.Vote.Height <= t.height || m.Vote.Height > t.height+4 || len(m.Vote.Extension) > 65536 {
			return
		}
		v, err := types.VoteFromProto(m.Vote)
		if err != nil || v.ValidateBasic() != nil || v.Round > 10000 {
			o.rejected.Add(1)
			return
		}
		// Only the signed canonical vote is retained. Extension payloads
		// are not part of this observer's attribution or verification contract.
		v.Extension = nil
		v.ExtensionSignature = nil
		select {
		case o.queue <- sample{v, now, e.Src.ID()}:
		default:
			o.dropped.Add(1)
		}
	}
}

func (o *observer) accept(s sample, set []validator) bool {
	v := s.vote
	if v.ValidatorIndex < 0 || int(v.ValidatorIndex) >= len(set) {
		return false
	}
	val := set[v.ValidatorIndex]
	if v.ValidatorAddress.String() != val.Address || v.Verify(o.node.chain, ed25519.PubKey(val.PK.Value)) != nil {
		return false
	}
	o.book.Observe(val.Address, v.Height, v.Round, int32(v.Type), s.peer, s.seen)
	return true
}

func (o *observer) serve(w http.ResponseWriter, _ *http.Request) {
	t := o.tip.Load()
	if t == nil || time.Since(t.at) > 4*time.Second {
		http.Error(w, "waiting for trusted head", 503)
		return
	}
	t.index.WriteObserver(w, o.node.chain, o.slug, t.height, false, t.names, o.Switch.Peers().Size())
}

// Only one goroutine updates membership and accepts votes. The P2P receive
// path timestamps and queues them before any validator query or verification.
func (o *observer) track(ctx context.Context) {
	tick := time.NewTicker(350 * time.Millisecond)
	defer tick.Stop()
	var labels votes.Names
	var refreshed time.Time
	var height int64
	var set []validator
	pending := make([]sample, 0, 2048)
	verify := func(s sample) {
		if !o.accept(s, set) {
			o.rejected.Add(1)
		} else {
			o.verified.Add(1)
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case s := <-o.queue:
			if s.vote.Height == height+1 {
				verify(s)
			} else if s.vote.Height > height+1 {
				if len(pending) < cap(pending) {
					pending = append(pending, s)
				} else {
					o.dropped.Add(1)
				}
			}
		case <-tick.C:
			h, err := o.node.head(ctx)
			if err != nil {
				continue
			}
			if h < height {
				continue
			}
			if h > height {
				validators, err := o.node.validators(ctx, h+1)
				if err != nil {
					continue
				}
				addresses := make([]string, len(validators))
				for i, v := range validators {
					addresses[i] = v.Address
				}
				o.book.Refresh(addresses)
				height, set = h, validators
				kept := pending[:0]
				for _, s := range pending {
					if time.Since(s.seen) > 4*time.Second {
						continue
					}
					if s.vote.Height == height+1 {
						verify(s)
					} else if s.vote.Height > height+1 {
						kept = append(kept, s)
					}
				}
				clear(pending[len(kept):])
				pending = kept
			}
			if time.Since(refreshed) > 5*time.Minute {
				labels = o.node.names(ctx)
				refreshed = time.Now()
			}
			o.tip.Store(&head{height, time.Now(), o.book.Index(), labels})
		}
	}
}

func (o *observer) report() {
	var h int64
	if t := o.tip.Load(); t != nil {
		h = t.height
	}
	total, fresh, _ := o.book.Coverage(h, "", time.Now())
	log.Printf("head=%d peers=%d dials=%d sessions=%d validators=%d fresh=%d verified=%d rejected=%d dropped=%d", h, o.Switch.Peers().Size(), o.dials.Load(), o.sessions.Load(), total, fresh, o.verified.Load(), o.rejected.Load(), o.dropped.Load())
}
