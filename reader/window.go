package reader

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/PFC-Validator/pledge-streamer/archive"
	"github.com/PFC-Validator/pledge-streamer/comet"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Window is the bounded RPC evidence store. It is independent of the full
// archive. Each database holds exactly one network and checkpoint.
type Window struct {
	db   *pgxpool.Pool
	lane archive.Lane
}

const WindowSlots = 2048

var ErrSlotConflict = errors.New("concurrent writer or unexpected previous slot")

// Existing windows predate slugs. Only their original chain-named lane may
// adopt that identity. A fork must start with a separate database.
const WindowSchema = `
CREATE TABLE IF NOT EXISTS rpc_window_identity (
 singleton boolean PRIMARY KEY CHECK(singleton), chain_id text NOT NULL, anchor_height bigint NOT NULL, anchor_hash text NOT NULL);
CREATE TABLE IF NOT EXISTS rpc_window (
 slot integer PRIMARY KEY CHECK(slot >= 0 AND slot < 2048),
 height bigint UNIQUE NOT NULL, hash text NOT NULL, block_time timestamptz NOT NULL,
 received_at timestamptz NOT NULL, source text NOT NULL, evidence bytea NOT NULL);
CREATE TABLE IF NOT EXISTS rpc_window_lane (
 singleton boolean PRIMARY KEY CHECK(singleton), slug text NOT NULL, incarnation integer NOT NULL);
`

type WindowHead struct {
	Chain    string    `json:"chain_id"`
	Height   int64     `json:"height"`
	Hash     string    `json:"hash"`
	Clock    time.Time `json:"block_time"`
	Received time.Time `json:"received_at"`
	Source   string    `json:"source"`
}

func (h *WindowHead) Cursor() comet.Cursor {
	if h == nil {
		return comet.Cursor{}
	}
	return comet.Cursor{Height: h.Height, Hash: h.Hash, Time: h.Clock}
}

// OpenWindow binds identity transactionally. The restored head is a resume
// point only and does not demonstrate current source health.
func OpenWindow(ctx context.Context, db *pgxpool.Pool, lane archive.Lane) (*Window, *WindowHead, error) {
	hash, err := hex.DecodeString(lane.AnchorHash)
	if db == nil || !slug.MatchString(lane.Slug) || lane.ChainID == "" || lane.Incarnation < 1 || lane.AnchorHeight < 1 || err != nil || len(hash) != 32 {
		return nil, nil, errors.New("invalid window identity")
	}
	h := &WindowHead{Chain: lane.ChainID}
	err = pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, WindowSchema); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, "INSERT INTO rpc_window_identity VALUES(true,$1,$2,$3) ON CONFLICT DO NOTHING", lane.ChainID, lane.AnchorHeight, lane.AnchorHash)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 1 || lane.Slug == lane.ChainID && lane.Incarnation == 1 {
			if _, err := tx.Exec(ctx, "INSERT INTO rpc_window_lane VALUES(true,$1,$2) ON CONFLICT DO NOTHING", lane.Slug, lane.Incarnation); err != nil {
				return err
			}
		}
		var ok bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM rpc_window_identity JOIN rpc_window_lane USING(singleton)
 WHERE chain_id=$1 AND anchor_height=$2 AND anchor_hash=$3 AND slug=$4 AND incarnation=$5)`, lane.ChainID, lane.AnchorHeight, lane.AnchorHash, lane.Slug, lane.Incarnation).Scan(&ok); err != nil {
			return err
		}
		if !ok {
			return errors.New("window belongs to another network or checkpoint")
		}
		err = tx.QueryRow(ctx, "SELECT height,hash,block_time,received_at,source FROM rpc_window ORDER BY height DESC LIMIT 1").Scan(&h.Height, &h.Hash, &h.Clock, &h.Received, &h.Source)
		if errors.Is(err, pgx.ErrNoRows) {
			h = nil
			return nil
		}
		return err
	})
	if err != nil {
		return nil, nil, err
	}
	return &Window{db: db, lane: lane}, h, nil
}

// Evidence produces the stable RPC response. Keep original result bytes in
// bytea to preserve JSON numbers and escaped NULs.
func Evidence(chain string, b comet.Block) ([]byte, error) {
	hashes := make([]string, len(b.Transactions))
	for i, tx := range b.Transactions {
		hashes[i] = tx.Hash
	}
	return json.Marshal(map[string]any{"chain_id": chain, "block_hash": b.Hash, "tx_hashes": hashes, "result": b.Results, "header": b.Header})
}

// Append accepts ordered, verified pairs from a single Stream consumer.
func (w *Window) Append(ctx context.Context, b comet.Block, received time.Time, source string) error {
	raw, err := Evidence(w.lane.ChainID, b)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	tag, err := w.db.Exec(ctx, `INSERT INTO rpc_window AS prev VALUES($1,$2,$3,$4,$5,$6,$7)
 ON CONFLICT(slot) DO UPDATE SET height=excluded.height,hash=excluded.hash,block_time=excluded.block_time,
 received_at=excluded.received_at,source=excluded.source,evidence=excluded.evidence WHERE prev.height=excluded.height-$8`,
		b.Height%WindowSlots, b.Height, b.Hash, b.Time, received, source, raw, WindowSlots)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrSlotConflict
	}
	return nil
}
func (w *Window) Evidence(ctx context.Context, height int64) ([]byte, error) {
	var data []byte
	err := w.db.QueryRow(ctx, "SELECT evidence FROM rpc_window WHERE height=$1", height).Scan(&data)
	return data, err
}
