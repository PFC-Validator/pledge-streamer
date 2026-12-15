package relay

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	rpc "github.com/cometbft/cometbft/rpc/client"
	channel "github.com/cosmos/ibc-go/v8/modules/core/04-channel/types"
	commitment "github.com/cosmos/ibc-go/v8/modules/core/23-commitment/types"
)

// Standby has no remote peers, observer routes, signing authority or listener.
// Do not import Phoenix paths from the inherited IBC store.
func (c Config) validateStandby(live bool) error {
	if c.Profile != ibc.Pledge2Slug || c.Chain != ibc.Pledge2Chain || !c.Standby || live ||
		c.Tx != nil || c.Journal != "" || c.MaxAttempts != 0 || c.Mesh != (Mesh{}) ||
		len(c.Peers) != 0 || len(c.Routes) != 0 || c.Feed != "" || !validEndpoint(c.RPC, true) {
		return errors.New("Pledge-2 standby requires its own local RPC only, without peers, routes, signer or broadcast")
	}
	return nil
}

type checkpoint struct {
	height int64
	hash   string
}

func pledge2Anchor() checkpoint { return checkpoint{ibc.Pledge2Height, ibc.Pledge2Hash} }

// The local Comet node is trusted. Identify the fork before accepting any new
// head, then test the versioned IBC store without choosing a channel or client.
func checkStandby(ctx context.Context, node Source, pin checkpoint) (int64, uint64, error) {
	return checkChain(ctx, node, ibc.Pledge2Chain, pin)
}

func checkChain(ctx context.Context, node Source, chain string, pin checkpoint) (int64, uint64, error) {
	want, err := hex.DecodeString(pin.hash)
	if err != nil || len(want) != 32 || pin.height <= 0 {
		return 0, 0, errors.New("invalid checkpoint")
	}
	anchor, err := node.Commit(ctx, &pin.height)
	if err != nil {
		return 0, 0, fmt.Errorf("embedded checkpoint unavailable: %w", err)
	}
	if anchor == nil || anchor.Header == nil || anchor.Commit == nil || anchor.Height != pin.height ||
		anchor.SignedHeader.ValidateBasic(chain) != nil || !bytes.Equal(anchor.Header.Hash(), want) ||
		!bytes.Equal(anchor.Commit.BlockID.Hash, want) {
		return 0, 0, errors.New("embedded checkpoint mismatch")
	}
	tip, err := node.Commit(ctx, nil)
	if err != nil {
		return 0, 0, err
	}
	if tip == nil || tip.Header == nil || tip.Commit == nil || tip.SignedHeader.ValidateBasic(chain) != nil ||
		tip.Height < pin.height || tip.Height < 3 || time.Since(tip.Time) > time.Minute || time.Until(tip.Time) > 10*time.Second ||
		tip.Height == pin.height && !bytes.Equal(tip.Header.Hash(), want) {
		return 0, 0, errors.New("stale or wrong embedded tip")
	}
	key := []byte(channel.KeyNextChannelSequence)
	h := tip.Height - 1
	r, err := node.ABCIQueryWithOptions(ctx, "/store/ibc/key", key, rpc.ABCIQueryOptions{Height: h, Prove: true})
	if err != nil {
		return 0, 0, fmt.Errorf("embedded IBC state: %w", err)
	}
	if r == nil || r.Response.Code != 0 || r.Response.Height != h || !bytes.Equal(r.Response.Key, key) || len(r.Response.Value) != 8 {
		return 0, 0, errors.New("invalid next-channel sequence response")
	}
	p, err := commitment.ConvertProofs(r.Response.ProofOps)
	if err != nil {
		return 0, 0, err
	}
	if err = p.VerifyMembership(commitment.GetSDKSpecs(), commitment.NewMerkleRoot(tip.AppHash), commitment.NewMerklePath("ibc", string(key)), r.Response.Value); err != nil {
		return 0, 0, fmt.Errorf("embedded IBC membership proof: %w", err)
	}
	return tip.Height, binary.BigEndian.Uint64(r.Response.Value), nil
}

func runStandby(ctx context.Context, c Config, once bool) error {
	node, err := connect(c.Chain, c.RPC, c.RPC, nil)
	if err != nil {
		return err
	}
	defer node.httpClient.CloseIdleConnections()
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		h, n, err := checkStandby(ctx, node, pledge2Anchor())
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return err
		}
		slog.Info("Pledge-2 standby proof verified", "chain_id", c.Chain, "height", h, "next_channel_sequence", n, "routes", 0, "broadcast", false)
		if once {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// CheckStandby runs one proof check without starting a listener or a signer.
func CheckStandby(ctx context.Context, c Config) error {
	if err := c.validateStandby(false); err != nil {
		return err
	}
	return runStandby(ctx, c, true)
}

// StandbyCheckpoint verifies the Pledge-2 fork pin and store membership for the
// private operator console. It does not enable any relay or signing capability.
func StandbyCheckpoint(ctx context.Context, local string) (int64, uint64, error) {
	node, err := connect(ibc.Pledge2Chain, local, local, nil)
	if err != nil {
		return 0, 0, err
	}
	defer node.httpClient.CloseIdleConnections()
	return checkStandby(ctx, node, pledge2Anchor())
}
