package relay

import (
	"context"
	core "github.com/cometbft/cometbft/rpc/core/types"
	cm "github.com/cometbft/cometbft/types"
	"testing"
)

type heightSource struct{ Source }

func (heightSource) Commit(_ context.Context, h *int64) (*core.ResultCommit, error) {
	height := int64(42)
	if h != nil {
		height = *h
	}
	return &core.ResultCommit{SignedHeader: cm.SignedHeader{Header: &cm.Header{Height: height}}}, nil
}
func TestExternalTarget(t *testing.T) {
	v := verifiedTarget{heightSource{}}
	tip, err := v.Commit(t.Context(), nil)
	if err != nil || tip.Height != 41 {
		t.Fatal("target must query last provable state")
	}
	h := int64(40)
	if c, err := v.Commit(t.Context(), &h); err != nil || c.Height != h {
		t.Fatal("shifted explicit height")
	}
	c := example(t, "phoenix-1")
	c.ExecutionRPC = "https://example.org:443"
	if _, err := c.validate(false); err == nil {
		t.Fatal("accepted external Phoenix execution")
	}
	c.Chain = "secret-4"
	c.Peers = map[string]string{"phoenix-1": "https://peer:8872"}
	c.Routes = c.Routes[:1]
	c.Routes[0].B.Chain = c.Chain
	if _, err := c.validate(false); err != nil {
		t.Fatal(err)
	}
	c.ExecutionRPC = "http://example.org:80"
	if _, err := c.validate(false); err == nil {
		t.Fatal("accepted plaintext")
	}
}
