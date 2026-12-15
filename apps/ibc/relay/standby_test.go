package relay

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	cmbytes "github.com/cometbft/cometbft/libs/bytes"
	rpc "github.com/cometbft/cometbft/rpc/client"
	ctypes "github.com/cometbft/cometbft/rpc/core/types"
	channel "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
)

func standbyExample(t *testing.T) Config {
	t.Helper()
	b, err := os.ReadFile("examples/pledge-2.json")
	if err != nil {
		t.Fatal(err)
	}
	var c Config
	if err = json.Unmarshal(b, &c); err != nil {
		t.Fatal(err)
	}
	if _, err = c.validate(false); err != nil {
		t.Fatal(err)
	}
	return c
}
func TestStandbyCannotRelay(t *testing.T) {
	c := standbyExample(t)
	if _, err := c.validate(true); err == nil {
		t.Fatal("accepted -broadcast")
	}
	for name, change := range map[string]func(*Config){
		"wrong slug":    func(c *Config) { c.Profile = "pledge-1" },
		"missing slug":  func(c *Config) { c.Profile = "" },
		"wrong chain":   func(c *Config) { c.Chain = "pledge-2" },
		"foreign chain": func(c *Config) { c.Chain = "phoenix-1" },
		"activation":    func(c *Config) { c.Standby = false },
		"fee policy":    func(c *Config) { c.Tx = &tx.Config{} },
		"journal":       func(c *Config) { c.Journal = "/tmp/ignored" },
		"route":         func(c *Config) { c.Routes = []ibc.Route{{}} },
		"peer":          func(c *Config) { c.Peers = map[string]string{"other": "https://other:8872"} },
		"mesh":          func(c *Config) { c.Mesh.Listen = ":8872" },
		"external rpc":  func(c *Config) { c.RPC = "https://remote:8871" },
	} {
		t.Run(name, func(t *testing.T) {
			d := c
			change(&d)
			if _, err := d.validate(false); err == nil {
				t.Fatal("unexpected standby acceptance")
			}
		})
	}
}

type changedSequence struct{ *prepareNode }

func (n changedSequence) ABCIQueryWithOptions(ctx context.Context, path string, key cmbytes.HexBytes, opts rpc.ABCIQueryOptions) (*ctypes.ResultABCIQuery, error) {
	r, err := n.prepareNode.ABCIQueryWithOptions(ctx, path, key, opts)
	if err == nil {
		r.Response.Value = binary.BigEndian.AppendUint64(nil, 999)
	}
	return r, err
}
func TestStandbyForkAndProof(t *testing.T) {
	n := newPrepareNode(t, ibc.End{Chain: ibc.Pledge2Chain, Channel: "channel-55"}, ibc.End{Chain: "synthetic-1", Channel: "channel-7"}, "07-tendermint-3", "07-tendermint-4")
	n.kv.Set([]byte(channel.KeyNextChannelSequence), binary.BigEndian.AppendUint64(nil, 56))
	n.seal(t, ibc.Pledge2Chain, time.Now())
	pin := checkpoint{3, hex.EncodeToString(n.tip.Header.Hash())}
	if h, next, err := checkStandby(t.Context(), n, pin); err != nil || h != 3 || next != 56 {
		t.Fatal(h, next, err)
	}
	if _, _, err := checkStandby(t.Context(), changedSequence{n}, pin); err == nil {
		t.Fatal("accepted false proof")
	}
	other := pin
	other.hash = "BCA9FC518DB30C3BBFB84E5E585F888C22548398A9C5C1E241EAA6D9ED3C8FEA"
	if _, _, err := checkStandby(t.Context(), n, other); err == nil {
		t.Fatal("accepted wrong fork at matching height and chain ID")
	}
}
func TestLocalStandby(t *testing.T) {
	if os.Getenv("STREAMER_TEST_CHAIN") != ibc.Pledge2Slug {
		t.Skip("requires a Pledge-2 reader on a loopback port")
	}
	c := standbyExample(t)
	c.RPC = os.Getenv("STREAMER_TEST_RPC")
	if err := CheckStandby(t.Context(), c); err != nil {
		t.Fatal(err)
	}
}

func TestTestnetChainProof(t *testing.T) {
	for _, chain := range []string{"provider", "osmo-test-5"} {
		n := newPrepareNode(t, ibc.End{Chain: chain, Channel: "channel-55"}, ibc.End{Chain: ibc.Pledge2Chain, Channel: "channel-7"}, "07-tendermint-3", "07-tendermint-4")
		n.kv.Set([]byte(channel.KeyNextChannelSequence), binary.BigEndian.AppendUint64(nil, 56))
		n.seal(t, chain, time.Now())
		pin := checkpoint{3, hex.EncodeToString(n.tip.Header.Hash())}
		if h, next, err := checkChain(t.Context(), n, chain, pin); err != nil || h != 3 || next != 56 {
			t.Fatal(h, next, err)
		}
		if _, _, err := checkChain(t.Context(), n, ibc.Pledge2Chain, pin); err == nil {
			t.Fatal("accepted cross-chain header")
		}
		if _, _, err := checkChain(t.Context(), changedSequence{n}, chain, pin); err == nil {
			t.Fatal("accepted invalid proof")
		}
	}
}
