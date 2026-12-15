package gqlapi

import (
	"context"
	"errors"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/tla/checkpoint"
	"github.com/jackc/pgx/v5"
)

// TlaLiquidityShadow returns only a closed, already materialized observation.
// A requested height must match exactly. Never substitute the published feed.
func (r *QueryResolver) TlaLiquidityShadow(ctx context.Context, args struct{ Height *int32 }) (*string, error) {
	if !r.shadow {
		return nil, nil
	}
	if args.Height != nil && *args.Height < 1 {
		return nil, errHeight
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var payload string
	err := readOne(ctx, r.db, `SELECT report::text FROM tla_shadow.reports
 WHERE incarnation=$1 AND version=$2 AND ($3::bigint IS NULL OR height=$3) ORDER BY height DESC LIMIT 1`, r.id, checkpoint.ReportVersion, args.Height).Scan(queryRow{ctx, []any{&payload}})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, errArchive
	}
	return textField(ctx, &payload)
}
