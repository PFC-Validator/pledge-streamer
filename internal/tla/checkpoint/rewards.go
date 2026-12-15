package checkpoint

import (
	"context"
	"encoding/json"
	"math/big"
	"time"

	"github.com/jackc/pgx/v5"
)

// RewardComparison holds two independent weekly amounts at the same closing
// spot. The theoretical amount follows the TLA headline's 52-week convention.
type RewardComparison struct {
	Height                                               int64
	AsOf                                                 time.Time
	LunaUSD, TheoreticalWeeklyLuna, TheoreticalWeeklyUSD *string
	ObservedWeeklyLuna, ObservedWeeklyUSD, ClaimedLuna   *string
	AfterHeight, ThroughHeight                           int64
	After, Through                                       *time.Time
	Intervals                                            int
}

func emission(s Checkpoint, annual string) *big.Rat {
	var list struct {
		Alliances []struct {
			Denom  string
			Weight string    `json:"reward_weight"`
			Start  time.Time `json:"reward_start_time"`
		}
		Pagination struct {
			Next string `json:"next_key"`
		}
	}
	if json.Unmarshal(s.Alliances, &list) != nil || list.Pagination.Next != "" {
		return nil
	}
	total := big.NewRat(1, 1)
	weights := map[string]*big.Rat{}
	for _, a := range list.Alliances {
		w := amount(a.Weight)
		if w == nil || a.Start.IsZero() || a.Denom == "" || weights[a.Denom] != nil {
			return nil
		}
		if !a.Start.Before(s.Time) {
			w = new(big.Rat)
		}
		weights[a.Denom] = w
		total.Add(total, w)
	}
	share := new(big.Rat)
	for _, lane := range groups {
		var cfg struct {
			Denom string `json:"alliance_token_denom"`
		}
		g := s.Groups[lane]
		if g == nil || json.Unmarshal(g.Connector, &cfg) != nil || weights[cfg.Denom] == nil {
			return nil
		}
		share.Add(share, weights[cfg.Denom])
		delete(weights, cfg.Denom)
	}
	return mul(amount(annual), ratio(share, total), big.NewRat(1, 52000000))
}

type settlement struct {
	height int64
	at     time.Time
	claims map[string]*big.Rat
}

func observed(out *RewardComparison, rows []settlement, usd *big.Rat) {
	if len(rows) < 2 {
		return
	}
	first, last := rows[0], rows[len(rows)-1]
	dt := last.at.Sub(first.at)
	if dt <= 0 || out.AsOf.Before(last.at) || out.AsOf.Sub(last.at) > 24*time.Hour {
		return
	}
	sum := new(big.Rat)
	for i, row := range rows {
		if i > 0 && (!row.at.After(rows[i-1].at) || row.height <= rows[i-1].height) {
			return
		}
		for _, lane := range groups {
			x := row.claims[lane]
			if x == nil {
				return
			}
			if i > 0 {
				sum.Add(sum, x)
			}
		}
	}
	out.AfterHeight, out.ThroughHeight = first.height, last.height
	out.After, out.Through = &first.at, &last.at
	out.Intervals = len(rows) - 1
	luna := mul(sum, big.NewRat(1, 1000000))
	weekly := mul(luna, big.NewRat(int64(7*24*time.Hour), int64(dt)))
	out.ClaimedLuna = decimal(luna)
	out.ObservedWeeklyLuna = decimal(weekly)
	out.ObservedWeeklyUSD = decimal(mul(weekly, usd))
}

// Resolve native claims directly from the same successful transactions as
// the staking callbacks. Reject partial, duplicated or ambiguous settlements.
func compareRewards(ctx context.Context, tx pgx.Tx, id int64, s Checkpoint, spot *string) (RewardComparison, error) {
	out := RewardComparison{Height: s.Height, AsOf: s.Time, LunaUSD: spot}
	if len(s.Alliances) == 0 || string(s.Alliances) == "null" {
		return out, nil
	}
	var usd *big.Rat
	if spot != nil {
		usd = amount(*spot)
	}
	var annual string
	err := tx.QueryRow(ctx, `SELECT coalesce((SELECT a->>'value'
 FROM jsonb_array_elements(b.block_results->'finalize_block_events') e,
 jsonb_array_elements(e->'attributes') a WHERE e->>'type'='mint' AND a->>'key'='annual_provisions' LIMIT 1),'')
 FROM blocks b WHERE incarnation_id=$1 AND height=$2 AND block_month=date_trunc('month',$3::timestamptz AT TIME ZONE 'UTC')::date`, id, s.Height, s.Time).Scan(&annual)
	if err != nil {
		return out, err
	}
	theory := emission(s, annual)
	out.TheoreticalWeeklyLuna = decimal(theory)
	out.TheoreticalWeeklyUSD = decimal(mul(theory, usd))
	connectors := map[string]string{}
	for _, lane := range groups {
		addr := s.Registry["CONNECTOR__"+lane]
		if addr == "" {
			return out, nil
		}
		connectors[lane] = addr
	}
	rows, e := tx.Query(ctx, `SELECT f.height,f.observed_at,f.lane,x.attributes FROM tla_shadow.flows f
 LEFT JOIN contract_events x ON x.incarnation_id=f.incarnation AND x.height=f.height
 AND x.block_month=date_trunc('month',f.observed_at AT TIME ZONE 'UTC')::date
 AND x.tx_index=f.tx_index AND x.contract=($4::jsonb->>f.lane) AND x.event_type='wasm'
 AND x.attributes @> '[{"key":"action","value":"ca/claim_rewards_callback"}]'::jsonb
 WHERE f.incarnation=$1 AND f.height<=$2 AND f.observed_at>=$3 AND f.kind='asset/update_rewards_callback'
 ORDER BY f.height,f.tx_index,f.event_index`, id, s.Height, s.Time.Add(-7*24*time.Hour), connectors)
	if e != nil {
		return out, e
	}
	defer rows.Close()
	var history []settlement
	for rows.Next() {
		var h int64
		var t time.Time
		var lane string
		var raw []byte
		if e = rows.Scan(&h, &t, &lane, &raw); e != nil {
			return out, e
		}
		if len(history) == 0 || h != history[len(history)-1].height {
			history = append(history, settlement{h, t.UTC(), map[string]*big.Rat{}})
		}
		var attrs []struct{ Key, Value string }
		if json.Unmarshal(raw, &attrs) != nil {
			return out, nil
		}
		claims := history[len(history)-1].claims
		for _, a := range attrs {
			if a.Key == "claimed" {
				const prefix = "native:uluna:"
				if claims[lane] != nil || len(a.Value) <= len(prefix) || a.Value[:len(prefix)] != prefix {
					return out, nil
				}
				n, err := number(a.Value[len(prefix):])
				if err != nil {
					return out, nil
				}
				claims[lane] = new(big.Rat).SetInt(n)
			}
		}
	}
	if rows.Err() != nil {
		return out, rows.Err()
	}
	observed(&out, history, usd)
	return out, nil
}
