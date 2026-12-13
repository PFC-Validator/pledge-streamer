package rollup

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Schema is installed only on databases with configured aggregators.
//
//go:embed schema.sql
var Schema string

type Evaluator interface {
	Eval(context.Context, []byte) (json.RawMessage, error)
}

type Processor struct {
	db   *pgxpool.Pool
	id   int64
	lane store.Lane
	m    Module
	vm   Evaluator
}

type input struct {
	Schema       int             `json:"schema"`
	Lane         string          `json:"lane"`
	ChainID      string          `json:"chain_id"`
	Incarnation  int             `json:"incarnation"`
	Name         string          `json:"name"`
	Version      int32           `json:"version"`
	CodeSHA256   string          `json:"code_sha256"`
	FromHeight   int64           `json:"from_height"`
	Height       int64           `json:"height"`
	BlockHash    string          `json:"block_hash"`
	Header       json.RawMessage `json:"header"`
	Results      json.RawMessage `json:"block_results"`
	StoreProfile string          `json:"store_profile,omitempty"`
	Changes      json.RawMessage `json:"changes,omitempty"`
	State        json.RawMessage `json:"state"`
}

// Bind uses a conditional insert so restarting a different module version is
// explicit. Neither renaming its file nor restarting resets the cursor.
func Bind(ctx context.Context, db *pgxpool.Pool, id int64, lane store.Lane, m Module, vm Evaluator) (*Processor, error) {
	tag, err := db.Exec(ctx, `INSERT INTO archive_aggregators
 (incarnation_id,name,version,code_sha256,start_height,store_profile,next_height,receipt_from)
 SELECT i.id,$2,$3,$4,$5,$6,$5,$5 FROM incarnations i CROSS JOIN lane_details l
 WHERE i.id=$1 AND i.chain_id=$7 AND i.incarnation=$8 AND l.singleton AND l.slug=$9
 AND i.anchor_height=$10 AND i.anchor_hash=decode($11,'hex')
 ON CONFLICT(incarnation_id,name,version) DO UPDATE SET name=excluded.name
 WHERE archive_aggregators.code_sha256=excluded.code_sha256
 AND archive_aggregators.start_height=excluded.start_height
 AND archive_aggregators.store_profile=excluded.store_profile`,
		id, m.Name, m.Version, m.SHA256, m.StartHeight, m.StoreProfile, lane.ChainID, lane.Incarnation, lane.Slug, lane.AnchorHeight, lane.AnchorHash)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, errors.New("mismatched lane or immutable aggregator pin")
	}
	return &Processor{db: db, id: id, lane: lane, m: m, vm: vm}, nil
}

// Extend the digest over every input since the last receipt, including
// blocks where the module updated state without emitting a summary.
func extend(previous string, payload []byte) string {
	h := sha256.New()
	h.Write([]byte("archive-input-v1\x00"))
	h.Write([]byte(previous))
	h.Write([]byte{0})
	h.Write(payload)
	return hex.EncodeToString(h.Sum(nil))
}

func receiptID(in input, digest string) string {
	// Fixed-order JSON fields avoid ambiguities in variable-length text and
	// keep IDs independent of database IDs, wall clocks and worker restarts.
	raw, _ := json.Marshal([]any{"archive-receipt-v1", in.Lane, in.ChainID, in.Incarnation, in.Name, in.Version, in.CodeSHA256, in.FromHeight, in.Height, in.BlockHash, digest})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// Step consumes at most one height. A missing block or selected store batch
// returns the unchanged cursor. Only the aggregator's own row is locked.
func (p *Processor) Step(ctx context.Context) (next int64, advanced bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	m := p.m
	in := input{Schema: 1, Lane: p.lane.Slug, ChainID: p.lane.ChainID, Incarnation: p.lane.Incarnation, Name: m.Name, Version: m.Version, CodeSHA256: m.SHA256, StoreProfile: m.StoreProfile}
	err = pgx.BeginFunc(ctx, p.db, func(tx pgx.Tx) error {
		var chain, last, parent string
		var month time.Time
		if err := tx.QueryRow(ctx, `SELECT next_height,receipt_from,state,rolling_sha256,last_hash FROM archive_aggregators
    WHERE incarnation_id=$1 AND name=$2 AND version=$3 AND code_sha256=$4 AND start_height=$5 AND store_profile=$6
    FOR UPDATE`, p.id, m.Name, m.Version, m.SHA256, m.StartHeight, m.StoreProfile).Scan(&in.Height, &in.FromHeight, &in.State, &chain, &last); err != nil {
			return err
		}
		next = in.Height
		err := tx.QueryRow(ctx, `SELECT b.block_month,encode(b.block_hash,'hex'),coalesce(encode(b.parent_hash,'hex'),''),
    b.header,b.block_results,c.changes
    FROM blocks b CROSS JOIN archive_retention r
    LEFT JOIN readnode_changes c ON c.incarnation_id=b.incarnation_id AND c.height=b.height
     AND c.block_hash=b.block_hash AND c.profile=$3 AND $3<>''
    WHERE b.incarnation_id=$1 AND b.height=$2 AND r.singleton
     AND (r.first_keep_month IS NULL OR b.block_month>=r.first_keep_month)
     AND ($3='' OR c.changes IS NOT NULL)`, p.id, in.Height, m.StoreProfile).Scan(&month, &in.BlockHash, &parent, &in.Header, &in.Results, &in.Changes)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if (in.Height > m.StartHeight && (last == "" || last != parent)) || (m.StoreProfile != "" && (len(in.Changes) == 0 || in.Changes[0] != '[')) {
			return fmt.Errorf("invalid block linkage or capture at %d", in.Height)
		}
		data, err := json.Marshal(in)
		if err != nil {
			return err
		}
		if len(data) > maxInput {
			return errors.New("aggregator input exceeds 8 MiB")
		}
		chain = extend(chain, data)
		raw, err := p.vm.Eval(ctx, data)
		if err != nil {
			return err
		}
		state, summary, err := decision(raw)
		if err != nil {
			return err
		}
		if summary != nil {
			_, err = tx.Exec(ctx, `INSERT INTO archive_receipts
    (incarnation_id,name,version,from_height,through_height,block_hash,code_sha256,input_sha256,receipt_id,summary,block_month)
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
				p.id, m.Name, m.Version, in.FromHeight, in.Height, in.BlockHash, m.SHA256, chain, receiptID(in, chain), summary, month)
			if err != nil {
				return err
			}
			chain = ""
			in.FromHeight = in.Height + 1
		}
		tag, err := tx.Exec(ctx, `UPDATE archive_aggregators SET next_height=$4+1::bigint,receipt_from=$5,state=$6,
   rolling_sha256=$7,last_hash=$8 WHERE incarnation_id=$1 AND name=$2 AND version=$3 AND next_height=$4`,
			p.id, m.Name, m.Version, in.Height, in.FromHeight, state, chain, in.BlockHash)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("aggregator cursor changed")
		}
		return nil
	})
	if err == nil && in.Height > 0 && in.BlockHash != "" {
		return in.Height + 1, true, nil
	}
	return next, false, err
}
