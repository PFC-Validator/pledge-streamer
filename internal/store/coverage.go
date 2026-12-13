package store

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
)

func (s *Store) Coverage(ctx context.Context, incarnationID int64) ([]Range, error) {
	return getCoverage(ctx, s.pool, incarnationID)
}

type querier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func getCoverage(ctx context.Context, runner querier, incarnationID int64) ([]Range, error) {
	rows, err := runner.Query(ctx, `SELECT start_height, end_height FROM coverage_ranges
		WHERE incarnation_id = $1 ORDER BY start_height`, incarnationID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Range])
}

func mergeRanges(ranges []Range) []Range {
	slices.SortFunc(ranges, func(a, b Range) int {
		if a.Start < b.Start {
			return -1
		}
		if a.Start > b.Start {
			return 1
		}
		return 0
	})
	merged := ranges[:0]
	for _, next := range ranges {
		n := len(merged)
		if n > 0 && next.Start-1 <= merged[n-1].End {
			merged[n-1].End = max(merged[n-1].End, next.End)
			continue
		}
		merged = append(merged, next)
	}
	return merged
}

func replaceCoverage(ctx context.Context, tx pgx.Tx, incarnationID int64, ranges []Range) error {
	if _, err := tx.Exec(ctx, `DELETE FROM coverage_ranges WHERE incarnation_id = $1`, incarnationID); err != nil {
		return err
	}
	starts, ends := make([]int64, 0, len(ranges)), make([]int64, 0, len(ranges))
	for _, item := range ranges {
		starts = append(starts, item.Start)
		ends = append(ends, item.End)
	}
	_, err := tx.Exec(ctx, `INSERT INTO coverage_ranges (incarnation_id, start_height, end_height)
		SELECT $1, first, last FROM unnest($2::bigint[], $3::bigint[]) AS heights(first, last)`, incarnationID, starts, ends)
	return err
}

// LiveNext initializes and returns the independently persisted live cursor.
func (s *Store) LiveNext(ctx context.Context, incarnationID, initial int64) (int64, error) {
	if initial < 1 {
		return 0, errors.New("live cursor requires a positive initial height")
	}
	var next int64
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := lockPartitions(ctx, tx, true); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO live_cursors (incarnation_id, next_height) VALUES ($1,$2)
			ON CONFLICT (incarnation_id) DO NOTHING`, incarnationID, initial); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT next_height FROM live_cursors WHERE incarnation_id = $1`, incarnationID).Scan(&next)
	})
	return next, err
}

// AdvanceLive moves the cursor after a successful contiguous write. Replaying
// blocks after a crash between their commit and this update is safe.
func (s *Store) AdvanceLive(ctx context.Context, incarnationID, nextHeight int64) error {
	if nextHeight < 1 {
		return errors.New("live cursor requires a positive next height")
	}
	tag, err := s.pool.Exec(ctx, `UPDATE live_cursors SET next_height = GREATEST(next_height, $2)
		WHERE incarnation_id = $1`, incarnationID, nextHeight)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("incarnation %d has no live cursor", incarnationID)
	}
	return nil
}
