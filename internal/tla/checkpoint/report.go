package checkpoint

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/tla"
	"github.com/jackc/pgx/v5"
)

type movement struct {
	StartHeight               int64
	StartTime                 time.Time
	DeltaUnits                string
	FlowULuna, RepricingULuna *string
	StartPositions            map[string]Position
}

func change(start, end *Pool, s Checkpoint, p0, p1 *big.Rat) movement {
	before, after := amount(start.Total), amount(end.Total)
	delta := new(big.Rat).Sub(after, before)

	var repricing *big.Rat
	if p0 != nil && p1 != nil {
		repricing = mul(after, new(big.Rat).Sub(p1, p0))
	}
	// Both observations are validated before the comparison.
	opening, _ := Reconcile(start)
	return movement{s.Height, s.Time, delta.FloatString(0), decimal(mul(delta, p0)), decimal(repricing), opening.Positions}
}

type laneReport struct {
	Applied, PreviousApplied json.RawMessage
	DistributionChanged      bool
	BudgetWindow             *rewardWindow
	EstimatedWeeklyLuna      *string
	Pools                    map[string]poolReport
	Movement                 map[string]map[string]movement
}
type report struct {
	Rewards              RewardComparison
	Version              int
	Height, AfterHeight  int64
	Hash                 string
	Time, AfterTime      time.Time
	Gauge, PreviousGauge json.RawMessage
	Model                string
	LunaUSD              *string
	Groups               map[string]laneReport
	Flows                json.RawMessage
	Gaps                 []string
}

// Publish materializes one closed interval, in order. No snapshot dependency,
// no network access and no speculative report across an unfinished range.
func Publish(ctx context.Context, conn *pgx.Conn, id int64) (int64, error) {
	return publish(ctx, conn, id, 0)
}

// Rebuild replaces one derived observation atomically after a baseline arrives.
func Rebuild(ctx context.Context, conn *pgx.Conn, id, target int64) error {
	if target <= 0 {
		return errors.New("invalid report height")
	}
	h, e := publish(ctx, conn, id, target)
	if e == nil && h == 0 {
		return errors.New("no closed interval for requested height")
	}
	return e
}
func publish(ctx context.Context, conn *pgx.Conn, id, target int64) (int64, error) {
	var h int64
	err := pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{IsoLevel: pgx.RepeatableRead}, func(tx pgx.Tx) error {
		var lo int64
		var from time.Time
		var raw, opening []byte
		err := tx.QueryRow(ctx, `SELECT r.lower_height,r.upper_height,a.block_time,b.observation,a.observation
 FROM tla_shadow.ranges r JOIN tla_shadow.checkpoints a ON a.incarnation=r.incarnation AND a.height=r.lower_height
 JOIN tla_shadow.checkpoints b ON b.incarnation=r.incarnation AND b.height=r.upper_height
 WHERE r.incarnation=$1 AND r.through_height=r.upper_height AND r.gap=''
 AND (r.upper_height=$3 OR ($3=0 AND NOT EXISTS (SELECT FROM tla_shadow.reports WHERE incarnation=$1 AND version=$2 AND height=r.upper_height)))
 ORDER BY r.lower_height LIMIT 1`, id, tla.ReportVersion, target).Scan(&lo, &h, &from, &raw, &opening)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		var s, prior Checkpoint
		if err = json.Unmarshal(opening, &prior); err != nil {
			return err
		}
		if err = prior.Validate(); err != nil {
			return err
		}
		if err = json.Unmarshal(raw, &s); err != nil {
			return err
		}
		if err = s.Validate(); err != nil {
			return err
		}
		if s.Height != h || !s.Time.After(from) {
			return errors.New("invalid checkpoint interval")
		}
		out := report{Version: tla.ReportVersion, Height: h, AfterHeight: lo, Hash: s.Hash, Time: s.Time, AfterTime: from, Gauge: s.Gauge, PreviousGauge: prior.Gauge, Model: "Closing reserve ratios and Creda supply indices. One quoted leg assumes equal reserve values. USDC.inj at par. Trailing callback-to-callback run rate using closing connector rates over up to seven days. Gross annualized estimates, not realized returns.", Groups: map[string]laneReport{}, Gaps: append([]string{}, s.Gaps...)}
		err = tx.QueryRow(ctx, `SELECT coalesce(jsonb_agg(jsonb_build_object('height',height,'time',observed_at,'tx',encode(tx_hash,'hex'),'index',event_index,'group',lane,'asset',asset,'wallet',wallet,'kind',kind,'units',lp::text,'shares',shares::text,'claimed',claimed::text,'attributes',attributes) ORDER BY height,tx_index,event_index),'[]') FROM tla_shadow.flows WHERE incarnation=$1 AND height>$2 AND height<=$3`, id, lo, h).Scan(&out.Flows)
		if err != nil {
			return err
		}
		baselines := map[string]Checkpoint{}
		for _, days := range []int{30, 90} {
			target := s.Time.AddDate(0, 0, -days)
			key := fmt.Sprintf("%dd", days)
			var prev Checkpoint
			err = tx.QueryRow(ctx, `SELECT observation FROM (
 SELECT height,observation,0 AS priority FROM tla_shadow.checkpoints WHERE incarnation=$1 AND block_time BETWEEN $2 AND $3
 UNION ALL SELECT height,observation,1 FROM tla_shadow.baselines WHERE incarnation=$1 AND block_time BETWEEN $2 AND $3
 ) candidates ORDER BY height DESC,priority LIMIT 1`, id, target.Add(-2*time.Hour), target).Scan(&raw)
			if errors.Is(err, pgx.ErrNoRows) {
				out.Gaps = append(out.Gaps, key+" baseline unavailable")
				continue
			}
			if err != nil {
				return err
			}
			if err = json.Unmarshal(raw, &prev); err != nil {
				return err
			}
			for _, gap := range prev.Gaps {
				out.Gaps = append(out.Gaps, key+" "+gap)
			}
			if err = prev.Validate(); err != nil {
				return err
			}
			baselines[key] = prev
		}
		book := markets(s)
		earlier := map[string]prices{}
		for key, prev := range baselines {
			earlier[key] = markets(prev)
		}
		history, err := samples(ctx, tx, id, s)
		if err != nil {
			return err
		}
		applied := map[string]bool{}
		var events []struct{ Group, Kind string }
		if err = json.Unmarshal(out.Flows, &events); err != nil {
			return err
		}
		for _, event := range events {
			switch event.Kind {
			case "asset/set_asset_reward_distribution", "asset/set_reward_distribution", "asset/update_reward_distribution":
				applied[event.Group] = true
			}
		}
		for _, name := range groups {
			g := s.Groups[name]
			w := weights(g)
			oldWeights := prior.Groups[name].Distribution
			changed := applied[name] || !bytes.Equal(oldWeights, g.Distribution)
			budget, window := runRate(g, history[name], s.Time)
			if changed {
				budget = nil
				out.Gaps = append(out.Gaps, name+" applied distribution changed during interval")
			}
			if budget == nil {
				out.Gaps = append(out.Gaps, name+" weekly estimate unavailable")
			}
			if w == nil {
				out.Gaps = append(out.Gaps, name+" applied weights unavailable")
			}
			lane := laneReport{Applied: g.Distribution, PreviousApplied: oldWeights, DistributionChanged: changed, BudgetWindow: window, EstimatedWeeklyLuna: decimal(budget), Pools: map[string]poolReport{}, Movement: map[string]map[string]movement{}}
			for asset, p := range g.Pools {
				quote := book.unit(asset, p)
				row, e := valuePool(p, quote, w[asset], budget)
				if e != nil {
					return e
				}
				lane.Pools[asset] = row
				if name == "stable" && asset == stableAnchor {
					out.LunaUSD = decimal(stableUSD(p))
				}
				for key, prev := range baselines {
					old := prev.Groups[name].Pools[asset]
					if old == nil {
						out.Gaps = append(out.Gaps, key+" absent at baseline "+name+" "+asset)
						continue
					}
					if prev.Groups[name].Contract != g.Contract || (old.Pair != "" && p.Pair != "" && old.Pair != p.Pair) {
						out.Gaps = append(out.Gaps, key+" changed pool "+name+" "+asset)
						continue
					}
					if lane.Movement[key] == nil {
						lane.Movement[key] = map[string]movement{}
					}
					lane.Movement[key][asset] = change(old, p, prev, earlier[key].unit(asset, old).price, quote.price)
				}
			}
			out.Groups[name] = lane
		}
		if out.LunaUSD == nil {
			out.Gaps = append(out.Gaps, "stable anchor unavailable")
		}
		out.Rewards, err = compareRewards(ctx, tx, id, s, out.LunaUSD)
		if err != nil {
			return err
		}
		if out.Rewards.TheoreticalWeeklyLuna == nil {
			out.Gaps = append(out.Gaps, "annual issuance unavailable")
		}
		if out.Rewards.ObservedWeeklyLuna == nil {
			out.Gaps = append(out.Gaps, "native claim window unavailable")
		}
		sort.Strings(out.Gaps)
		_, err = tx.Exec(ctx, "INSERT INTO tla_shadow.reports(incarnation,version,height,report) VALUES($1,$2,$3,$4) ON CONFLICT (incarnation,version,height) DO UPDATE SET report=excluded.report", id, tla.ReportVersion, h, out)
		return err
	})
	return h, err
}

const stableAnchor = "cw20:terra1vc5qy9gw7a2hwfavhyrtcslpjq0e4yxrg6q5456f2zm9j8us2hgstg40lv"
