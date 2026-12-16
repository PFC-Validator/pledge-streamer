// Package votes observes newly accepted consensus votes on an embedded reader.
// A relay peer is the local sender, never proof of validator ownership.
package votes

import (
	"sync/atomic"
	"time"
)

type Source[P ~string] struct {
	Peer   P         `json:"peer_id"`
	Seen   time.Time `json:"seen_at"`
	Height int64     `json:"height"`
	Round  int32     `json:"round"`
	Phase  string    `json:"phase"`
}

// Replace the immutable index on each committed validator set, preserving
// existing slots. The consensus thread never waits on the monitor or a peer.
type voteSlots[P ~string] map[string]*atomic.Pointer[Source[P]]
type Book[P ~string] struct{ active atomic.Pointer[voteSlots[P]] }
type Index[P ~string] struct{ slots *voteSlots[P] }

func (b *Book[P]) Index() Index[P]   { return Index[P]{b.active.Load()} }
func (b *Book[P]) Initialized() bool { return b.active.Load() != nil }

func (b *Book[P]) Refresh(addresses []string) {
	prior := b.active.Load()
	next := make(voteSlots[P], len(addresses))
	for _, key := range addresses {
		if prior != nil {
			next[key] = (*prior)[key]
		}
		if next[key] == nil {
			next[key] = new(atomic.Pointer[Source[P]])
		}
	}
	b.active.Store(&next)
}

// Observe is called serially for newly accepted votes from a remote peer.
// Phase values are the prevote and precommit wire tags used by both hosts.
func (b *Book[P]) Observe(address string, height int64, round int32, kind int32, peer P, seen time.Time) {
	slots := b.active.Load()
	if slots == nil || peer == "" || height <= 0 || round < 0 {
		return
	}
	slot := (*slots)[address]
	if slot == nil {
		return
	}
	phase := "prevote"
	switch kind {
	case 2:
		phase = "precommit"
	case 1:
	default:
		return
	}
	if last := slot.Load(); last != nil {
		if height < last.Height || (height == last.Height && (round < last.Round || (round == last.Round && (last.Phase == "precommit" || phase == "prevote")))) {
			return
		}
	}
	slot.Store(&Source[P]{Peer: peer, Seen: seen, Height: height, Round: round, Phase: phase})
}

func (v *Source[P]) fresh(h int64, now time.Time) bool {
	if v == nil || h <= 0 || v.Height < h-1 || v.Height > h+1 {
		return false
	}
	age := now.Sub(v.Seen)
	return age >= 0 && age < 15*time.Second
}

func (b *Book[P]) Coverage(height int64, next string, now time.Time) (total, fresh int, mapped bool) {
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
func (b *Book[P]) Relay(address string, height int64, now time.Time) P {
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
