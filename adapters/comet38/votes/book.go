// Package votes observes newly accepted consensus votes on an embedded reader.
// A relay peer is the local sender, never proof of validator ownership.
package votes

import (
	"sync/atomic"
	"time"

	"github.com/cometbft/cometbft/p2p"
	proto "github.com/cometbft/cometbft/proto/tendermint/types"

	"github.com/cometbft/cometbft/types"
)

type Observer interface {
	SetVoteObserver(func(*types.Vote, p2p.ID, time.Time))
}

type Source struct {
	Peer   p2p.ID    `json:"peer_id"`
	Seen   time.Time `json:"seen_at"`
	Height int64     `json:"height"`
	Round  int32     `json:"round"`
	Phase  string    `json:"phase"`
}

// Replace the immutable index on each committed validator set, preserving
// existing slots. The consensus thread never waits on the monitor or a peer.
type voteSlots map[string]*atomic.Pointer[Source]
type Book struct{ active atomic.Pointer[voteSlots] }

func (b *Book) Refresh(set *types.ValidatorSet) {
	prior := b.active.Load()
	next := make(voteSlots, set.Size())
	for _, v := range set.Validators {
		key := v.Address.String()
		if prior != nil {
			next[key] = (*prior)[key]
		}
		if next[key] == nil {
			next[key] = new(atomic.Pointer[Source])
		}
	}
	b.active.Store(&next)
}

// Called serially by Comet only for a new, authenticated peer vote.
func (b *Book) Observe(v *types.Vote, peer p2p.ID, seen time.Time) {
	slots := b.active.Load()
	if slots == nil || v == nil || peer == "" || v.Height <= 0 || v.Round < 0 {
		return
	}
	slot := (*slots)[v.ValidatorAddress.String()]
	if slot == nil {
		return
	}
	phase := "prevote"
	switch v.Type {
	case proto.PrecommitType:
		phase = "precommit"
	case proto.PrevoteType:
	default:
		return
	}
	if last := slot.Load(); last != nil {
		if v.Height < last.Height || (v.Height == last.Height && (v.Round < last.Round || (v.Round == last.Round && (last.Phase == "precommit" || phase == "prevote")))) {
			return
		}
	}
	slot.Store(&Source{Peer: peer, Seen: seen, Height: v.Height, Round: v.Round, Phase: phase})
}

func (v *Source) fresh(h int64, now time.Time) bool {
	if v == nil || h <= 0 || v.Height < h-1 || v.Height > h+1 {
		return false
	}
	age := now.Sub(v.Seen)
	return age >= 0 && age < 15*time.Second
}

func (b *Book) Coverage(height int64, next string, now time.Time) (total, fresh int, mapped bool) {
	if slots := b.active.Load(); slots != nil {
		for addr, slot := range *slots {
			total++
			if slot.Load().fresh(height, now) {
				fresh++
				mapped = mapped || addr == next
			}
		}
	}
	return
}

// Relay returns the most recent forwarding peer only while the sample is fresh.
func (b *Book) Relay(address string, height int64, now time.Time) p2p.ID {
	if b != nil {
		if slots := b.active.Load(); slots != nil {
			if slot := (*slots)[address]; slot != nil {
				if v := slot.Load(); v.fresh(height, now) {
					return v.Peer
				}
			}
		}
	}
	return ""
}
