package store

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

// StateRecord uses the reader journal representation. A nil value on an
// ordinary write is the empty byte string. Only Delete denotes absence.
type StateRecord struct {
	Store  string `json:"store"`
	Key    []byte `json:"key"`
	Value  []byte `json:"value"`
	Delete bool   `json:"delete"`
}

func validName(s string) bool {
	return len(s) <= 256 && strings.TrimSpace(s) != "" && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

// WriteState binds a trusted local export to both the archived block ID and
// the post-commit application hash. It does not validate Merkle proofs.
func (s *Store) WriteState(ctx context.Context, id, height int64, hash, root []byte, profile string, records []StateRecord, baseline bool) error {
	return s.writeState(ctx, id, height, hash, root, profile, records, baseline, nil)
}

// WriteCapture validates a reader batch while retaining its original JSON for
// idempotent retries, including extension fields used by downstream consumers.
func (s *Store) WriteCapture(ctx context.Context, id, height int64, hash, root []byte, profile string, data json.RawMessage) error {
	var records []StateRecord
	if err := json.Unmarshal(data, &records); err != nil {
		return fmt.Errorf("invalid capture writes: %w", err)
	}
	return s.writeState(ctx, id, height, hash, root, profile, records, false, data)
}

func (s *Store) writeState(ctx context.Context, id, height int64, hash, root []byte, profile string, records []StateRecord, baseline bool, data json.RawMessage) error {
	if height < 1 || len(hash) != 32 || len(root) != 32 || !validName(profile) || records == nil || len(records) > 100000 {
		return errors.New("invalid state capture")
	}
	remaining := 8 << 20
	for _, r := range records {
		remaining -= len(r.Store) + len(r.Key) + len(r.Value) + 64
		if !validName(r.Store) || len(r.Key) == 0 || remaining < 0 || r.Delete && len(r.Value) != 0 {
			return errors.New("invalid state write or capture too large")
		}
	}
	args := []any{id, height, hash, profile, base64.StdEncoding.EncodeToString(root), fmt.Sprintf("%X", root)}
	const anchor = ` FROM blocks WHERE incarnation_id=$1 AND height=$2 AND block_hash=$3
 AND block_results->>'app_hash' IN ($5,$6)`
	if !baseline {
		if data == nil {
			var err error
			data, err = json.Marshal(records)
			if err != nil {
				return err
			}
		}
		res, err := s.pool.Exec(ctx, `INSERT INTO readnode_changes(incarnation_id,height,block_hash,profile,changes)
 SELECT incarnation_id,height,block_hash,$4,$7`+anchor+`
 ON CONFLICT(incarnation_id,height,profile) DO UPDATE SET block_hash=excluded.block_hash
 WHERE readnode_changes.block_hash=excluded.block_hash AND readnode_changes.changes=excluded.changes`, append(args, data)...)
		if err != nil {
			return err
		}
		if res.RowsAffected() != 1 {
			return fmt.Errorf("%w: unarchived or conflicting capture at %d", ErrConflict, height)
		}
		return nil
	}
	if len(records) == 0 {
		return errors.New("empty state baseline")
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := lockPartitions(ctx, tx, true); err != nil {
			return err
		}
		var month time.Time
		if err := tx.QueryRow(ctx, `SELECT block_month FROM blocks WHERE incarnation_id=$1 AND height=$2 AND block_hash=$3 AND block_results->>'app_hash' IN ($4,$5)`, id, height, hash, args[4], args[5]).Scan(&month); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrConflict
			}
			return err
		}
		batch := new(pgx.Batch)
		for _, r := range records {
			value := r.Value
			if r.Delete {
				value = nil
			} else if value == nil {
				value = []byte{}
			}
			batch.Queue(`INSERT INTO state_baselines(incarnation_id,block_month,height,profile,store,key,value)
 VALUES ($1,$2,$3,$4,$5,$6,$7)
 ON CONFLICT(incarnation_id,block_month,profile,store,key_hash,height)
 DO UPDATE SET key=excluded.key WHERE state_baselines.key=excluded.key
 AND state_baselines.value IS NOT DISTINCT FROM excluded.value`, id, month, height, profile, r.Store, r.Key, value)
		}
		results := tx.SendBatch(ctx, batch)
		defer results.Close()
		for range records {
			res, err := results.Exec()
			if err != nil {
				return err
			}
			if res.RowsAffected() != 1 {
				return ErrConflict
			}
		}
		return results.Close()
	})
}
