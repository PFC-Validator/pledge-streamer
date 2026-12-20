// Package terra supplies the Phoenix-only GraphQL fields and reports.
package terra

import (
	"context"
	"errors"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/tla"
	"github.com/jackc/pgx/v5"
)

const Cohorts = `
extend type Query {
 """Count senders by UTC month of first successful direct execution in retained history. The RFC3339 [from, until) window filters first calls. Use senderKind terra20 for short Terra addresses."""
 contractCohorts(contract: String!, from: String, until: String, maxHeight: Int,
   senderKind: String): ContractCohorts!
}
`

const Schema = `
extend type Query {
 tlaLiquidity: TLALiquidity
 tlaLiquidityShadow(height: Int): String
 tlaRewards(height: Int): TLARewards
}
type TLARewards { height: Int!, asOf: String!, lunaUSD: String, theoreticalWeeklyLuna: String, theoreticalWeeklyUSD: String, observedWeeklyLuna: String, observedWeeklyUSD: String, claimedLuna: String, afterHeight: Int, throughHeight: Int, after: String, through: String, intervals: Int! }
type TLALiquidity { thenNow: String!, current: String, earning: String, source: String!, asOf: String!, builtAt: String!, coverage: String!, digest: String!, gaps: [String!]!, estimates: String }
`

// Module uses the host's bounded row reader and output accounting.
type Module struct {
	Read     func(context.Context, string, any, ...any) error
	Charge   func(context.Context, int) error
	ID       int64
	Snapshot tla.Cache
	Shadow   bool
}

func SenderPredicate(kind string) (string, error) {
	if kind != "terra20" {
		return "", errors.New("senderKind must be terra20 or omitted")
	}
	return "m.sender ~ '^terra1[023456789acdefghjklmnpqrstuvwxyz]{38}$'", nil
}

func (r *Module) TlaLiquidity() *tla.View {
	if r == nil {
		return nil
	}
	return r.Snapshot.Load()
}

// TlaLiquidityShadow returns only a closed, already materialized observation.
// A requested height must match exactly. Never substitute the published feed.
func (r *Module) TlaLiquidityShadow(ctx context.Context, args struct{ Height *int32 }) (*string, error) {
	if r == nil || !r.Shadow {
		return nil, nil
	}
	if args.Height != nil && *args.Height < 1 {
		return nil, errors.New("height must be positive")
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var payload string
	err := r.Read(ctx, `SELECT report::text FROM tla_shadow.reports
 WHERE incarnation=$1 AND version=$2 AND ($3::bigint IS NULL OR height=$3) ORDER BY height DESC LIMIT 1`, &payload, r.ID, tla.ReportVersion, args.Height)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.New("archive query unavailable")
	}
	return &payload, r.Charge(ctx, len(payload))
}

type tlaRewards struct {
	Height, Intervals                                                                                                        int32
	AsOf                                                                                                                     string
	LunaUSD, TheoreticalWeeklyLuna, TheoreticalWeeklyUSD, ObservedWeeklyLuna, ObservedWeeklyUSD, ClaimedLuna, After, Through *string
	AfterHeight, ThroughHeight                                                                                               *int32
}

func (r *Module) TlaRewards(ctx context.Context, args struct{ Height *int32 }) (*tlaRewards, error) {
	if r == nil || !r.Shadow {
		return nil, nil
	}
	if args.Height != nil && *args.Height < 1 {
		return nil, errors.New("height must be positive")
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var record tlaRewards
	err := r.Read(ctx, `SELECT report->'Rewards' FROM tla_shadow.reports
 WHERE incarnation=$1 AND version=$2 AND report ? 'Rewards' AND ($3::bigint IS NULL OR height=$3)
 ORDER BY height DESC LIMIT 1`, &record, r.ID, tla.ReportVersion, args.Height)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.New("archive query unavailable")
	}
	if record.Intervals == 0 {
		record.AfterHeight = nil
		record.ThroughHeight = nil
	}
	return &record, r.Charge(ctx, 1024)
}
