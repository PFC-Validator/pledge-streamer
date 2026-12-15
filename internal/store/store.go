// Package store implements the durable Pledgeway block archive.
package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/txwire"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/001_shared_archive.sql
var sharedArchiveSchema string

//go:embed migrations/002_lane_archive.sql
var laneArchiveSchema string

//go:embed migrations/003_history.sql
var historySchema string

const SchemaVersion = 3

const partitionLock int64 = 364732918722564112

// ErrExpired is returned for blocks in months retired by retention.
var ErrExpired = errors.New("block month is outside the archive retention window")

// ErrConflict indicates two incompatible observations for the same archive lane.
var ErrConflict = errors.New("archive block conflict")

type Lane struct {
	Slug         string
	ChainID      string
	Incarnation  int
	AnchorHeight int64
	AnchorHash   string
}

type Block struct {
	Height          int64
	Time            time.Time
	Hash            string
	ParentHash      string
	ProposerAddress string
	Header          json.RawMessage
	LastCommit      json.RawMessage
	Results         json.RawMessage
	Transactions    []Transaction
}

type Transaction struct {
	Raw                []byte
	Code               uint32
	GasWanted, GasUsed int64
	Memo               string
	Messages           []Message
}

type Message = txwire.Message

type Range struct {
	Start int64 `json:"start_height"`
	End   int64 `json:"end_height"`
}

type Store struct{ pool *pgxpool.Pool }

func Open(ctx context.Context, dsn string) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close()              { s.pool.Close() }
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

func (s *Store) Migrate(ctx context.Context) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := lockPartitions(ctx, tx, false); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS archive_schema_migrations
			(version integer PRIMARY KEY)`); err != nil {
			return err
		}
		var version int
		if err := tx.QueryRow(ctx, `SELECT COALESCE(MAX(version), 0) FROM archive_schema_migrations`).Scan(&version); err != nil {
			return err
		}
		migrations := [SchemaVersion]string{sharedArchiveSchema, laneArchiveSchema, historySchema}
		if version > len(migrations) {
			return fmt.Errorf("archive schema version %d is newer than this binary", version)
		}
		for i := version; i < len(migrations); i++ {
			if _, err := tx.Exec(ctx, migrations[i]); err != nil {
				return fmt.Errorf("apply schema migration %d: %w", i+1, err)
			}
			if i+1 == 3 {
				if err := addHistoryPartitions(ctx, tx); err != nil {
					return err
				}
			}
			if _, err := tx.Exec(ctx, `INSERT INTO archive_schema_migrations VALUES ($1)`, i+1); err != nil {
				return err
			}
		}
		return nil
	})
}

// EnsureLane binds the database to one lane and registers its immutable incarnation.
func (s *Store) EnsureLane(ctx context.Context, lane Lane) (int64, error) {
	if lane.Slug == "" || lane.ChainID == "" || lane.Incarnation < 1 || lane.AnchorHeight < 1 {
		return 0, errors.New("lane requires slug, incarnation, chain ID, and positive anchor height")
	}
	hash, err := decodeHex(lane.AnchorHash, 32, false)
	if err != nil {
		return 0, fmt.Errorf("lane anchor hash: %w", err)
	}
	var id, existingHeight int64
	var existingChainID string
	var existingHash []byte
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := lockPartitions(ctx, tx, true); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO lane_details (slug) VALUES ($1)
			ON CONFLICT (singleton) DO NOTHING`, lane.Slug); err != nil {
			return err
		}
		var databaseLane string
		if err := tx.QueryRow(ctx, `SELECT slug FROM lane_details WHERE singleton`).Scan(&databaseLane); err != nil {
			return err
		}
		if databaseLane != lane.Slug {
			return fmt.Errorf("%w: archive database belongs to lane %q, got %q", ErrConflict, databaseLane, lane.Slug)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO incarnations (incarnation, chain_id, anchor_height, anchor_hash)
			VALUES ($1, $2, $3, $4) ON CONFLICT (incarnation) DO NOTHING`,
			lane.Incarnation, lane.ChainID, lane.AnchorHeight, hash); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT id, chain_id, anchor_height, anchor_hash
			FROM incarnations WHERE incarnation = $1`, lane.Incarnation).
			Scan(&id, &existingChainID, &existingHeight, &existingHash)
	})
	if err != nil {
		return 0, err
	}
	if existingChainID != lane.ChainID || existingHeight != lane.AnchorHeight || !bytes.Equal(existingHash, hash) {
		return 0, fmt.Errorf("%w: lane %s incarnation %d has a different chain ID or anchor", ErrConflict, lane.Slug, lane.Incarnation)
	}
	return id, nil
}

type blockHeader struct {
	ChainID string `json:"chain_id"`
}

type preparedBlock struct {
	Block
	chainID      string
	hash, parent []byte
	proposer     []byte
	month        time.Time
	results      []executionResult
	finalize     []event
}

func prepareBlock(block Block) (preparedBlock, error) {
	if block.Height < 1 || block.Height == math.MaxInt64 || block.Time.IsZero() ||
		block.Time.Year() < 1 || block.Time.Year() > 9998 {
		return preparedBlock{}, errors.New("block height or time out of range")
	}
	hash, err := decodeHex(block.Hash, 32, false)
	if err != nil {
		return preparedBlock{}, fmt.Errorf("block hash: %w", err)
	}
	parent, err := decodeHex(block.ParentHash, 32, true)
	if err != nil {
		return preparedBlock{}, fmt.Errorf("parent hash: %w", err)
	}
	proposer, err := decodeHex(block.ProposerAddress, 0, true)
	if err != nil {
		return preparedBlock{}, fmt.Errorf("proposer address: %w", err)
	}

	var header blockHeader
	if err := json.Unmarshal(block.Header, &header); err != nil || header.ChainID == "" {
		return preparedBlock{}, errors.New("block header lacks a valid chain ID")
	}
	var result *struct {
		Transactions []executionResult `json:"txs_results"`
		Finalize     []event           `json:"finalize_block_events"`
	}
	if err := json.Unmarshal(block.Results, &result); err != nil || result == nil {
		return preparedBlock{}, errors.New("block results must be a JSON object")
	}
	if len(result.Transactions) != len(block.Transactions) {
		return preparedBlock{}, errors.New("transaction result count does not match block body")
	}
	for i, transaction := range block.Transactions {
		code := result.Transactions[i].Code
		if code == "" {
			code = "0"
		}
		value, err := code.Int64()
		if len(transaction.Raw) == 0 || err != nil || value != int64(transaction.Code) {
			return preparedBlock{}, fmt.Errorf("invalid raw transaction or execution code at index %d", i)
		}
	}
	block.Time = block.Time.UTC().Truncate(time.Microsecond)
	return preparedBlock{block, header.ChainID, hash, parent, proposer, utcMonth(block.Time), result.Transactions, result.Finalize}, nil
}

type storedBlock struct {
	height       int64
	time         time.Time
	hash, parent []byte
}

func validateBlock(block preparedBlock, blocks map[int64]storedBlock) error {
	if existing, ok := blocks[block.Height]; ok && (!bytes.Equal(existing.hash, block.hash) ||
		!bytes.Equal(existing.parent, block.parent) || !existing.time.Equal(block.Time)) {
		return fmt.Errorf("%w: height %d already has a different block", ErrConflict, block.Height)
	}
	if previous, ok := blocks[block.Height-1]; ok && (!bytes.Equal(previous.hash, block.parent) || block.Time.Before(previous.time)) {
		return fmt.Errorf("%w: discontinuity between heights %d and %d", ErrConflict, block.Height-1, block.Height)
	}
	if next, ok := blocks[block.Height+1]; ok && (!bytes.Equal(next.parent, block.hash) || next.time.Before(block.Time)) {
		return fmt.Errorf("%w: discontinuity between heights %d and %d", ErrConflict, block.Height, block.Height+1)
	}
	return nil
}

// WriteBlocks commits source data, query projections, and coverage together.
func (s *Store) WriteBlocks(ctx context.Context, incarnationID int64, blocks []Block) error {
	return s.writeBlocks(ctx, incarnationID, blocks, false)
}

// WriteLive serializes the live cursor with the archive write. A previously
// filled height still needs to be verified before it can advance the cursor.
func (s *Store) WriteLive(ctx context.Context, incarnationID int64, block Block) error {
	return s.writeBlocks(ctx, incarnationID, []Block{block}, true)
}

func (s *Store) writeBlocks(ctx context.Context, incarnationID int64, blocks []Block, live bool) error {
	if len(blocks) == 0 {
		return nil
	}

	prepared := make([]preparedBlock, 0, len(blocks))
	months := make(map[time.Time]struct{})
	heights := make([]int64, 0, len(blocks)*3)
	for _, block := range blocks {
		item, err := prepareBlock(block)
		if err != nil {
			return fmt.Errorf("prepare height %d: %w", block.Height, err)
		}
		prepared = append(prepared, item)
		months[item.month] = struct{}{}
		heights = append(heights, item.Height-1, item.Height, item.Height+1)
	}
	slices.Sort(heights)
	heights = slices.Compact(heights)
	if err := s.ensurePartitions(ctx, months); err != nil {
		return err
	}

	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := lockPartitions(ctx, tx, true); err != nil {
			return err
		}
		if err := checkFloor(ctx, tx, months); err != nil {
			return err
		}

		var chainID string
		var anchorHeight int64
		var anchorHash []byte
		if err := tx.QueryRow(ctx, `SELECT chain_id, anchor_height, anchor_hash
			FROM incarnations WHERE id = $1 FOR UPDATE`, incarnationID).Scan(&chainID, &anchorHeight, &anchorHash); err != nil {
			return fmt.Errorf("load incarnation %d: %w", incarnationID, err)
		}
		known, err := neighbors(ctx, tx, incarnationID, heights)
		if err != nil {
			return err
		}
		if live {
			h := blocks[0].Height
			_, exists := known[h]
			tag, err := tx.Exec(ctx, `INSERT INTO live_cursors (incarnation_id, next_height) VALUES ($1,$2)
                ON CONFLICT (incarnation_id) DO UPDATE
                SET next_height = GREATEST(live_cursors.next_height, EXCLUDED.next_height)
                WHERE live_cursors.next_height = EXCLUDED.next_height - 1
                OR ($3 AND live_cursors.next_height >= EXCLUDED.next_height)`, incarnationID, h+1, exists)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return fmt.Errorf("%w: noncontiguous live height %d", ErrConflict, h)
			}
		}
		pending := make(map[int64]preparedBlock, len(prepared))
		batch := &pgx.Batch{}
		newRanges := make([]Range, 0, len(prepared))
		for _, block := range prepared {
			if block.chainID != chainID || (block.Height == anchorHeight && !bytes.Equal(block.hash, anchorHash)) ||
				(block.Height == anchorHeight+1 && !bytes.Equal(block.parent, anchorHash)) {
				return fmt.Errorf("%w: unexpected chain ID or anchor at height %d", ErrConflict, block.Height)
			}
			if err := validateBlock(block, known); err != nil {
				return err
			}
			if previous, queued := pending[block.Height]; queued {
				if !reflect.DeepEqual(previous.Block, block.Block) {
					return fmt.Errorf("%w: different payloads at height %d", ErrConflict, block.Height)
				}
				continue
			}
			if _, ok := known[block.Height]; ok {
				if err := verifyReplay(ctx, tx, incarnationID, block); err != nil {
					return err
				}
				continue
			}
			pending[block.Height] = block
			queueBlock(batch, incarnationID, block)
			known[block.Height] = storedBlock{block.Height, block.Time, block.hash, block.parent}
			newRanges = append(newRanges, Range{block.Height, block.Height})
		}
		if batch.Len() == 0 {
			return nil
		}
		if err := tx.SendBatch(ctx, batch).Close(); err != nil {
			return fmt.Errorf("store incarnation %d batch: %w", incarnationID, err)
		}
		coverage, err := getCoverage(ctx, tx, incarnationID)
		if err != nil {
			return err
		}
		return replaceCoverage(ctx, tx, incarnationID, mergeRanges(append(coverage, newRanges...)))
	})
}

// Compare JSONB values to ignore object key ordering and whitespace without
// losing precision or the order of events, attributes and transaction results.
func verifyReplay(ctx context.Context, tx pgx.Tx, id int64, block preparedBlock) error {
	raw := make([][]byte, len(block.Transactions))
	for i, txn := range block.Transactions {
		raw[i] = txn.Raw
	}
	var same bool
	err := tx.QueryRow(ctx, `SELECT header = $4::jsonb
        AND last_commit IS NOT DISTINCT FROM $5::jsonb
        AND block_results = $6::jsonb
        AND ARRAY(SELECT raw_tx FROM transactions
                  WHERE incarnation_id=$1 AND block_month=$2 AND height=$3 ORDER BY tx_index) = $7::bytea[]
        FROM blocks WHERE incarnation_id=$1 AND block_month=$2 AND height=$3`,
		id, block.month, block.Height, block.Header, block.LastCommit, block.Results, raw).Scan(&same)
	if err != nil {
		return fmt.Errorf("verify height %d: %w", block.Height, err)
	}
	if !same {
		return fmt.Errorf("%w: changed block payload at height %d", ErrConflict, block.Height)
	}
	return nil
}

func neighbors(ctx context.Context, tx pgx.Tx, incarnationID int64, heights []int64) (map[int64]storedBlock, error) {
	rows, err := tx.Query(ctx, `SELECT height, block_time, block_hash, parent_hash
		FROM blocks WHERE incarnation_id = $1 AND height = ANY($2)`, incarnationID, heights)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	known := make(map[int64]storedBlock, len(heights))
	for rows.Next() {
		var block storedBlock
		if err := rows.Scan(&block.height, &block.time, &block.hash, &block.parent); err != nil {
			return nil, err
		}
		if _, found := known[block.height]; found {
			return nil, fmt.Errorf("%w: duplicate stored height %d", ErrConflict, block.height)
		}
		known[block.height] = block
	}
	return known, rows.Err()
}

func queueBlock(batch *pgx.Batch, incarnationID int64, block preparedBlock) {
	batch.Queue(`INSERT INTO blocks (incarnation_id, block_month, height, block_time, block_hash, parent_hash,
		proposer_address, header, last_commit, block_results, history_indexed) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
		incarnationID, block.month, block.Height, block.Time, block.hash, block.parent,
		block.proposer, block.Header, block.LastCommit, block.Results, true)
	for i, tx := range block.Transactions {
		hash := sha256.Sum256(tx.Raw)
		batch.Queue(`INSERT INTO transactions (incarnation_id, block_month, height, tx_index, tx_hash, raw_tx,
			result_code, gas_wanted, gas_used, memo) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
			incarnationID, block.month, block.Height, i, hash[:], tx.Raw, tx.Code, tx.GasWanted, tx.GasUsed, tx.Memo)
		for j, msg := range tx.Messages {
			batch.Queue(`INSERT INTO messages (incarnation_id, block_month, height, tx_index, message_index, type_url, sender,
				contract_address, body) VALUES ($1,$2,$3,$4,$5,$6,NULLIF($7,''),NULLIF($8,''),$9)`,
				incarnationID, block.month, block.Height, i, j, msg.TypeURL, msg.Sender, msg.ContractAddress, msg.Body)
		}
		activity, transfers := project(tx, block.results[i].Events)
		for address, roles := range activity {
			batch.Queue(`INSERT INTO account_activity (incarnation_id, block_month, height, tx_index, address, roles, block_time)
				VALUES ($1,$2,$3,$4,$5,$6,$7)`, incarnationID, block.month, block.Height, i, address, roles, block.Time)
		}
		for j, transfer := range transfers {
			batch.Queue(`INSERT INTO transfers (incarnation_id, block_month, height, tx_index, transfer_index,
				sender, recipient, denom, amount, event_index) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::text::numeric,$10)`,
				incarnationID, block.month, block.Height, i, j, transfer.Sender, transfer.Recipient, transfer.Denom, transfer.Amount, transfer.EventIndex)
		}
	}
	if !queueHistory(batch, incarnationID, block) {
		batch.Queue(`UPDATE blocks SET messages_complete=false WHERE incarnation_id=$1 AND block_month=$2 AND height=$3`, incarnationID, block.month, block.Height)
	}
}

func decodeHex(value string, size int, optional bool) ([]byte, error) {
	value = strings.TrimPrefix(strings.TrimPrefix(value, "0x"), "0X")
	if value == "" && optional {
		return nil, nil
	}
	decoded, err := hex.DecodeString(value)
	if err != nil || len(decoded) == 0 || (size != 0 && len(decoded) != size) {
		return nil, errors.New("invalid hex value or length")
	}
	return decoded, nil
}
