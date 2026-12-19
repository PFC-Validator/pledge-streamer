package relay

import (
	"bytes"
	"context"
	"errors"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/light"
	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay/tx"
	cmthttp "github.com/cometbft/cometbft/rpc/client/http"
	core "github.com/cometbft/cometbft/rpc/core/types"
	"log/slog"
	"net/http"
	"time"
)

type executionNode interface {
	tx.RPC
	blocks
}

// A verified reader can prove store H-1 using header H. Present that
// committed height only for target state queries. Peers still see H.
type verifiedTarget struct{ Source }

func (v verifiedTarget) Commit(ctx context.Context, h *int64) (*core.ResultCommit, error) {
	if h != nil {
		return v.Source.Commit(ctx, h)
	}
	tip, err := v.Source.Commit(ctx, nil)
	if err != nil {
		return nil, err
	}
	if tip == nil || tip.Header == nil || tip.Height < 3 {
		return nil, errors.New("missing verified tip")
	}
	previous := tip.Height - 1
	return v.Source.Commit(ctx, &previous)
}

// Only transaction operations use the configured external node. Packet
// data, IBC state and results come from the local verified reader.
type external struct {
	*cmthttp.HTTP
	reader Source
}

func externalNode(url string, reader Source) (*external, error) {
	client := &http.Client{Timeout: 6 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	remote, err := cmthttp.NewWithClient(url, "/websocket", client)
	if err != nil {
		return nil, err
	}
	return &external{remote, reader}, nil
}

func (e *external) Status(ctx context.Context) (*core.ResultStatus, error) {
	status, err := e.HTTP.Status(ctx)
	if err != nil {
		return nil, err
	}
	tip, err := e.reader.Commit(ctx, nil)
	if err != nil {
		return nil, err
	}
	if status == nil || status.NodeInfo.Network != "secret-4" || status.SyncInfo.CatchingUp || tip == nil || tip.Header == nil || tip.ChainID != "secret-4" || time.Since(tip.Time) > time.Minute || time.Until(tip.Time) > 10*time.Second {
		return nil, errors.New("unavailable Secret execution or verified head")
	}
	lag := status.SyncInfo.LatestBlockHeight - tip.Height
	if lag < 0 || lag > 10 {
		return nil, errors.New("Secret execution height out of range")
	}
	h := tip.Height
	remote, err := e.HTTP.Commit(ctx, &h)
	if err != nil {
		return nil, err
	}
	if remote == nil || remote.Header == nil || !bytes.Equal(remote.Header.Hash(), tip.Header.Hash()) {
		return nil, errors.New("Secret execution fork mismatch")
	}
	return status, nil
}

func (e *external) Block(ctx context.Context, h *int64) (*core.ResultBlock, error) {
	if h == nil {
		return nil, errors.New("explicit height required")
	}
	c, err := e.reader.Commit(ctx, h)
	if err != nil {
		return nil, err
	}
	b, err := e.HTTP.Block(ctx, h)
	if err != nil {
		return nil, err
	}
	if c == nil || c.Header == nil || c.Height != *h || b == nil || b.Block == nil || !bytes.Equal(c.Header.Hash(), b.Block.Header.Hash()) || !bytes.Equal(c.DataHash, b.Block.Txs.Hash()) {
		return nil, errors.New("unverified execution block")
	}
	return b, nil
}
func (e *external) BlockResults(ctx context.Context, h *int64) (*core.ResultBlockResults, error) {
	return e.reader.BlockResults(ctx, h)
}

// Exercise both client update directions even when the channel is idle.
func (w *worker) probe(ctx context.Context) error {
	for {
		check, cancel := context.WithTimeout(ctx, 40*time.Second)
		err := w.checkPaths(check)
		cancel()
		delay := 5 * time.Minute
		if err != nil {
			slog.Warn("relay preflight deferred", "chain", w.cfg.Chain, "error", err)
			delay = 45 * time.Second
			if errors.Is(err, errReaderStarting) {
				delay = 5 * time.Second
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
	}
}

var errReaderStarting = errors.New("waiting for fresh reader observations")

func (w *worker) checkPaths(ctx context.Context) error {
	// The RPC listener can be reachable before its first verified head.
	// Use the same freshness gate as the packet loop on both ends.
	if _, err := w.local.snapshot(ctx); err != nil {
		return errors.Join(errReaderStarting, err)
	}
	status, err := w.execution.Status(ctx)
	if err != nil {
		return err
	}
	if status == nil || status.NodeInfo.Network != w.cfg.Chain || status.SyncInfo.CatchingUp {
		return errors.New("execution unavailable")
	}
	local, _, err := head(ctx, w.target, w.cfg.Chain)
	if err != nil {
		return err
	}
	for id, peer := range w.peers {
		if _, err := peer.snapshot(ctx); err != nil {
			return errors.Join(errReaderStarting, err)
		}
		remote, _, err := head(ctx, peer, id)
		if err != nil {
			return err
		}
		for _, r := range paths(w.cfg.Routes, w.cfg.Chain, id) {
			conn, err := checkPath(ctx, w.target, r.A, r.B, int64(local.RevisionHeight))
			if err != nil {
				return err
			}
			other, err := checkPath(ctx, peer, r.B, r.A, int64(remote.RevisionHeight)-1)
			if err != nil {
				return err
			}
			if conn.ClientId != other.Counterparty.ClientId || conn.Counterparty.ClientId != other.ClientId {
				return errors.New("mismatched channel clients")
			}
			updates, _, err := light.Update(w.validators.Context(ctx), peer, w.target, id, w.cfg.Chain, conn.ClientId, remote, w.signer)
			if err != nil {
				return err
			}
			slog.Info("verified relay path", "chain", w.cfg.Chain, "height", local, "peer", id, "peer_height", remote, "client", conn.ClientId, "updates", len(updates), "broadcast", false)
		}
	}
	return nil
}
