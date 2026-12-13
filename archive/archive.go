// Package archive ingests committed CometBFT block/result pairs into the
// PostgreSQL archive. Each handle binds one incarnation.
package archive

import (
	"context"
	"encoding/json"
	"errors"
	"math"

	"github.com/PFC-Validator/pledge-streamer/comet"
	"github.com/PFC-Validator/pledge-streamer/internal/ingest"
	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Lane = store.Lane
type Range = store.Range
type EndpointConfig = comet.EndpointConfig

var ErrConflict = store.ErrConflict
var ErrExpired = store.ErrExpired

type Archive struct {
	db   *store.Store
	lane Lane
	id   int64
}

// IndexHistory builds message and event indexes for up to limit (1–100)
// previously archived blocks. Call until it returns zero after upgrading.
func (a *Archive) IndexHistory(ctx context.Context, limit int) (int, error) {
	return a.db.IndexHistory(ctx, a.id, limit)
}

// Open applies pending migrations and verifies the immutable lane identity.
func Open(ctx context.Context, dsn string, lane Lane) (*Archive, error) {
	db, err := store.Open(ctx, dsn)
	if err != nil {
		return nil, err
	}
	if err := db.Migrate(ctx); err != nil {
		db.Close()
		return nil, err
	}
	id, err := db.EnsureLane(ctx, lane)
	if err != nil {
		db.Close()
		return nil, err
	}
	return &Archive{db: db, lane: lane, id: id}, nil
}

// Attach opens an existing lane without applying migrations, creating rows
// or moving the cursor. Callers can check Lane before allowing writes.
func Attach(ctx context.Context, dsn, slug, chain string, incarnation int) (*Archive, error) {
	if slug == "" || chain == "" || incarnation < 1 {
		return nil, ErrConflict
	}
	db, err := store.Open(ctx, dsn)
	if err != nil {
		return nil, err
	}
	a := &Archive{db: db, lane: Lane{Slug: slug, ChainID: chain, Incarnation: incarnation}}
	err = db.Pool().QueryRow(ctx, `SELECT i.id,i.anchor_height,encode(i.anchor_hash,'hex')
 FROM incarnations i CROSS JOIN lane_details d
 WHERE d.singleton AND d.slug=$1 AND i.chain_id=$2 AND i.incarnation=$3`, slug, chain, incarnation).Scan(&a.id, &a.lane.AnchorHeight, &a.lane.AnchorHash)
	if err != nil {
		db.Close()
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrConflict
		}
		return nil, err
	}
	return a, nil
}

func (a *Archive) Lane() Lane { return a.lane }

func (a *Archive) Close()                                        { a.db.Close() }
func (a *Archive) Pool() *pgxpool.Pool                           { return a.db.Pool() }
func (a *Archive) ID() int64                                     { return a.id }
func (a *Archive) Coverage(ctx context.Context) ([]Range, error) { return a.db.Coverage(ctx, a.id) }
func (a *Archive) LiveNext(ctx context.Context, initial int64) (int64, error) {
	return a.db.LiveNext(ctx, a.id, initial)
}

// Write accepts the result objects of /block and /block_results, without the
// JSON-RPC envelopes. Only live observations advance the contiguous cursor.
func (a *Archive) Write(ctx context.Context, height int64, block, results json.RawMessage, live bool) error {
	pair, err := comet.DecodeBlock(a.lane.ChainID, height, block, results)
	if err != nil {
		return err
	}
	projected := ingest.ProjectBlock(pair)
	if live {
		return a.db.WriteLive(ctx, a.id, projected)
	}
	return a.db.WriteBlocks(ctx, a.id, []store.Block{projected})
}

// Fill returns uncovered inclusive ranges, newest first. A dry run makes no
// network requests. After a partial failure, successful heights stay committed.
func (a *Archive) Fill(ctx context.Context, from, to int64, endpoints []EndpointConfig, dryRun bool) ([]Range, error) {
	if from < 1 || to < from || to == math.MaxInt64 {
		return nil, errors.New("invalid inclusive fill interval")
	}
	gaps := func() ([]Range, error) {
		covered, err := a.Coverage(ctx)
		if err != nil {
			return nil, err
		}
		return ingest.MissingRanges(from, to, covered), nil
	}
	missing, err := gaps()
	if err != nil || dryRun || len(missing) == 0 {
		return missing, err
	}
	client, err := comet.New(comet.Config{ChainID: a.lane.ChainID, AnchorHeight: a.lane.AnchorHeight, AnchorHash: a.lane.AnchorHash, Endpoints: endpoints})
	if err != nil {
		return missing, err
	}
	job := ingest.New(client, a.db, a.id, 4, 32)
	fillErr := job.Backfill(ctx, from, to)
	remaining, err := gaps()
	return remaining, errors.Join(fillErr, err)
}
