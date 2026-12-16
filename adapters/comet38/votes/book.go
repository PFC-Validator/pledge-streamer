// Package votes observes newly accepted consensus votes on an embedded reader.
// A relay peer is the local sender, never proof of validator ownership.
package votes

import (
	"time"

	shared "github.com/PFC-Validator/pledge-streamer/votes"
	"github.com/cometbft/cometbft/p2p"
	"github.com/cometbft/cometbft/types"
)

type Observer interface {
	SetVoteObserver(func(*types.Vote, p2p.ID, time.Time))
}

type Source = shared.Source[p2p.ID]
type Book struct{ shared.Book[p2p.ID] }

func (b *Book) Refresh(set *types.ValidatorSet) {
	addresses := make([]string, 0, set.Size())
	for _, v := range set.Validators {
		addresses = append(addresses, v.Address.String())
	}
	b.Book.Refresh(addresses)
}
func (b *Book) Observe(v *types.Vote, peer p2p.ID, seen time.Time) {
	if v != nil {
		b.Book.Observe(v.ValidatorAddress.String(), v.Height, v.Round, int32(v.Type), peer, seen)
	}
}

// Keep nil receivers safe for hosts that disable observation.
func (b *Book) Relay(address string, height int64, now time.Time) p2p.ID {
	if b == nil {
		return ""
	}
	return b.Book.Relay(address, height, now)
}
