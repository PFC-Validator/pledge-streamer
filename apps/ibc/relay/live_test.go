package relay

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/proof"
	"github.com/cosmos/cosmos-sdk/types/bech32"
)

// Optional read-only smoke check against the operator's own loopback listeners.
// It never creates a signer or a transaction. It can check already relayed acks
// because the destination stores the acknowledgement commitment.
func TestLocalReader(t *testing.T) {
	chain := os.Getenv("STREAMER_TEST_CHAIN")
	if chain == "" || chain == ibc.Pledge2Slug {
		t.Skip("requires local reader")
	}
	cfg := example(t, chain)
	ctx := t.Context()
	n, err := connect(chain, os.Getenv("STREAMER_TEST_RPC"), os.Getenv("STREAMER_TEST_FEED"), nil)
	if err != nil {
		t.Fatal(err)
	}
	h, _, err := head(ctx, n, chain)
	if err != nil {
		t.Fatal(err)
	}
	height := int64(h.RevisionHeight)
	for peer := range cfg.Peers {
		for _, r := range paths(cfg.Routes, chain, peer) {
			c, err := checkPath(ctx, n, r.A, r.B, height-1)
			if err != nil {
				t.Error(err)
				continue
			}
			t.Log(chain, r.A.Channel, peer, r.B.Channel, c.ClientId)
		}
	}
	s, err := n.snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Log("head", height, "events", len(s.Events))
	c, err := n.Commit(ctx, &height)
	if err != nil {
		t.Fatal(err)
	}
	signer, _ := bech32.ConvertAndEncode(map[string]string{"injective-1": "inj", "phoenix-1": "terra", "osmosis-1": "osmo"}[chain], make([]byte, 20))
	for i := len(s.Events) - 1; i >= 0; i-- {
		hint := s.Events[i]
		if hint.Kind != ibc.WriteAck || hint.Height >= height {
			continue
		}
		block, err := n.BlockResults(ctx, &hint.Height)
		if err != nil {
			t.Fatal(err)
		}
		packet, ack, err := extract(block, hint)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = proof.Build(ctx, n, "ack", packet, ack, h, c.AppHash, signer); err != nil {
			t.Fatal(err)
		}
		t.Log("verified ack", hint.Src.Chain, hint.Sequence, "at", height)
		return
	}
	t.Log("no write_acknowledgement in current window")
}
func example(t *testing.T, chain string) Config {
	t.Helper()
	b, err := os.ReadFile("examples/" + chain + ".json")
	if err != nil {
		t.Fatal(err)
	}
	var cfg Config
	if err = json.Unmarshal(b, &cfg); err != nil {
		t.Fatal(err)
	}
	if _, err = cfg.validate(false); err != nil || cfg.Chain != chain || cfg.Tx != nil || len(cfg.Peers) != 2 || len(cfg.Routes) != 2 {
		t.Fatal("bad sample", chain, err)
	}
	return cfg
}
func TestExamples(t *testing.T) {
	for _, id := range []string{"phoenix-1", "injective-1", "osmosis-1"} {
		cfg := example(t, id)
		for peer := range cfg.Peers {
			other := example(t, peer)
			a, b := paths(cfg.Routes, id, peer), paths(other.Routes, peer, id)
			if len(a) != 1 || len(b) != 1 || a[0].A != b[0].B || a[0].B != b[0].A {
				t.Fatal("mismatched peer channels")
			}
		}
	}
}
