//go:build votehook

package tendermint34

import (
	"github.com/tendermint/tendermint/consensus"
	"testing"
)

func TestHostHook(t *testing.T) {
	var state consensus.State
	var src observer = &state
	var m voteMonitor
	src.SetVoteObserver(m.observe)
	src.SetVoteObserver(nil)
}
