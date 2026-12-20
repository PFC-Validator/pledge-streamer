package gqlapi

import (
	"context"

	"github.com/PFC-Validator/pledge-streamer/gqlapi/terra"
	"github.com/PFC-Validator/pledge-streamer/internal/tla"
)

var terraModule = chainModule{
	cohorts:         terra.Cohorts,
	senderPredicate: terra.SenderPredicate,
	extension:       terra.Schema,
	configure: func(r *Root, opts Options) {
		r.Module = &terra.Module{
			ID: r.id, Snapshot: tla.Cache{Path: opts.TLASnapshot}, Shadow: opts.TLAShadow,
			Read: func(ctx context.Context, sql string, dest any, args ...any) error {
				return readOne(ctx, r.db, sql, args...).Scan(queryRow{ctx, []any{dest}})
			},
			Charge: chargeOutput,
		}
	},
}

type liquidity struct{ tla.View }

func (q *archiveQuery) TlaLiquidity() *liquidity {
	view := q.QueryResolver.TlaLiquidity()
	if view == nil {
		return nil
	}
	return &liquidity{*view}
}

func (v liquidity) ThenNow(ctx context.Context) (string, error) {
	return v.View.ThenNow, chargeOutput(ctx, len(v.View.ThenNow))
}
func (v liquidity) Current(ctx context.Context) (*string, error) {
	return textField(ctx, v.View.Current)
}
func (v liquidity) Earning(ctx context.Context) (*string, error) {
	return textField(ctx, v.View.Earning)
}
func (v liquidity) Estimates(ctx context.Context) (*string, error) {
	return textField(ctx, v.View.Estimates)
}
