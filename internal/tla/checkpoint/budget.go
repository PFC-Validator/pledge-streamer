package checkpoint

import (
	"context"
	"encoding/json"
	"math/big"
	"time"

	"github.com/jackc/pgx/v5"
)

// A callback settles the period ending at its timestamp. Exclude the first
// amount because the start of its accrual is unknown. Hourly checkpoint
// boundaries are independent of harvest cadence.
type rewardSample struct {
	At      time.Time
	Rewards []string
}
type rewardWindow struct {
	After, Through time.Time
	Settlements    int
}

func runRate(g *Group, samples []rewardSample, asof time.Time) (*big.Rat, *rewardWindow) {
	if len(samples) < 2 {
		return nil, nil
	}
	first := samples[0].At
	end := samples[len(samples)-1].At
	if end.After(asof) || asof.Sub(end) > 24*time.Hour || !first.Before(end) {
		return nil, nil
	}
	var receipts []string
	for i, s := range samples {
		if i > 0 && s.At.Before(samples[i-1].At) {
			return nil, nil
		}
		if s.At.Equal(first) {
			continue
		}
		if len(s.Rewards) == 0 {
			return nil, nil
		}
		receipts = append(receipts, s.Rewards...)
	}
	window := rewardWindow{first, end, len(receipts)}
	return weekly(g, receipts, int64(end.Sub(first)/time.Second)), &window
}

func samples(ctx context.Context, tx pgx.Tx, id int64, s Checkpoint) (map[string][]rewardSample, error) {
	rows, e := tx.Query(ctx, `SELECT lane,contract,observed_at,attributes FROM tla_shadow.flows
 WHERE incarnation=$1 AND height<=$2 AND observed_at>=$3 AND kind='asset/update_rewards_callback'
 ORDER BY height,tx_index,event_index`, id, s.Height, s.Time.Add(-7*24*time.Hour))
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	out := map[string][]rewardSample{}
	for rows.Next() {
		var lane, contract string
		var raw []byte
		var sample rewardSample
		if e = rows.Scan(&lane, &contract, &sample.At, &raw); e != nil {
			return nil, e
		}
		sample.At = sample.At.UTC()
		if s.Groups[lane] == nil || s.Groups[lane].Contract != contract {
			continue
		}
		var attrs []struct{ Key, Value string }
		if e = json.Unmarshal(raw, &attrs); e != nil {
			return nil, e
		}
		for _, a := range attrs {
			if a.Key == "rewards" {
				sample.Rewards = append(sample.Rewards, a.Value)
			}
		}
		out[lane] = append(out[lane], sample)
	}
	return out, rows.Err()
}
