package relay

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestLiveBlockPeer(t *testing.T) {
	a := os.Getenv("STREAMER_TEST_BLOCK_PEER")
	if a == "" {
		t.Skip("no live peer")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 24*time.Second)
	defer cancel()
	blocks := make(chan blockHint, 1)
	e := make(chan error, 1)
	go func() { e <- followBlocks(ctx, os.Getenv("STREAMER_TEST_CHAIN"), a, blocks) }()
	select {
	case x := <-blocks:
		t.Log(x.block.Height, x.block.Hash(), len(x.block.Data.Txs))
	case err := <-e:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
