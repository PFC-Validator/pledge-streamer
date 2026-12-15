package gqlapi

import (
	"context"
	"errors"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/tla"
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
 WHERE incarnation=$1 AND version=$2 AND ($3::bigint IS NULL OR height=$3) ORDER BY height DESC LIMIT 1`, r.id, tla.ReportVersion, args.Height).Scan(queryRow{ctx, []any{&payload}})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, errArchive
	}
	return textField(ctx, &payload)
}

type tlaRewards struct {
	Height, Intervals                                                                                                        int32
	AsOf                                                                                                                     string
	LunaUSD, TheoreticalWeeklyLuna, TheoreticalWeeklyUSD, ObservedWeeklyLuna, ObservedWeeklyUSD, ClaimedLuna, After, Through *string
	AfterHeight, ThroughHeight                                                                                               *int32
}

func (r *QueryResolver) TlaRewards(ctx context.Context, args struct{ Height *int32 }) (*tlaRewards, error) {
	if !r.shadow {
		return nil, nil
	}
	if args.Height != nil && *args.Height < 1 {
		return nil, errHeight
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var record tlaRewards
	err := readOne(ctx, r.db, `SELECT report->'Rewards' FROM tla_shadow.reports
 WHERE incarnation=$1 AND version=$2 AND report ? 'Rewards' AND ($3::bigint IS NULL OR height=$3)
 ORDER BY height DESC LIMIT 1`, r.id, tla.ReportVersion, args.Height).Scan(queryRow{ctx, []any{&record}})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, errArchive
	}
	if record.Intervals == 0 {
		record.AfterHeight = nil
		record.ThroughHeight = nil
	}
	return &record, chargeOutput(ctx, 1024)
}
