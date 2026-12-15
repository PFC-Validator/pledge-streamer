package checkpoint

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

//go:embed projection.sql
var schema string

func Install(ctx context.Context, conn *pgx.Conn) error { _, err := conn.Exec(ctx, schema); return err }

// Import records an observation only when its canonical block is present.
// Append in height order to avoid retroactively changing a processed range.
func Import(ctx context.Context, conn *pgx.Conn, id int64, s Checkpoint) error {
	if e := s.Validate(); e != nil {
		return e
	}
	return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if _, e := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended('tla-shadow',$1))", id); e != nil {
			return e
		}
		raw, e := verified(ctx, tx, id, s)
		if e != nil {
			return e
		}
		var latest int64
		var same bool
		if e = tx.QueryRow(ctx, `SELECT coalesce(max(height),0),coalesce(bool_or(height=$2 AND observation=$3::jsonb),false)
 FROM tla_shadow.checkpoints WHERE incarnation=$1`, id, s.Height, raw).Scan(&latest, &same); e != nil {
			return e
		}
		if same {
			return nil
		}
		if latest >= s.Height {
			return errors.New("conflicting or out-of-order checkpoint")
		}
		if _, e = tx.Exec(ctx, `INSERT INTO tla_shadow.checkpoints VALUES ($1,$2,$3,$4,$5)`, id, s.Height, s.Hash, s.Time, raw); e != nil {
			return e
		}
		b := new(pgx.Batch)
		for name, g := range s.Groups {
			for asset, p := range g.Pools {
				result, e := Reconcile(p)
				if e != nil {
					return e
				}
				reserves := p.Reserves
				if p.SingleAsset != nil {
					reserves = nil
				}
				b.Queue(`INSERT INTO tla_shadow.pools (incarnation,height,lane,contract,asset,total,amp_denom,compounder_lp,unattributed,reserves,positions,single_asset)
 VALUES ($1,$2,$3,$4,$5,$6::text::numeric,NULLIF($7,''),$8::text::numeric,$9::text::numeric,$10,$11,$12)`,
					id, s.Height, name, g.Contract, asset, p.Total, p.Denom, result.Compounder, result.Unattributed, reserves, result.Positions, p.SingleAsset)
			}
		}
		if e = tx.SendBatch(ctx, b).Close(); e != nil {
			return e
		}
		if latest > 0 {
			_, e = tx.Exec(ctx, `INSERT INTO tla_shadow.ranges VALUES ($1,$2,$3,$2,'pending')`, id, latest, s.Height)
		}
		return e
	})
}

type flow struct{ Kind, Wallet, Asset, LP, Shares, Claim string }

func parse(attrs []byte) (flow, error) {
	var pairs []struct{ Key, Value string }
	if err := json.Unmarshal(attrs, &pairs); err != nil {
		return flow{}, err
	}
	fields := make(map[string]string)
	repeated := map[string]bool{}
	for _, kv := range pairs {
		switch kv.Key {
		case "action", "user", "asset", "assets", "amount", "share", "reward_amount":
			if _, ok := fields[kv.Key]; ok {
				repeated[kv.Key] = true
			}
			fields[kv.Key] = kv.Value
		}
	}
	if repeated["action"] {
		return flow{}, errors.New("ambiguous action")
	}
	f := flow{Kind: fields["action"]}
	switch f.Kind {
	case "asset/stake", "asset/unstake":
		if repeated["user"] || repeated["asset"] || repeated["amount"] || repeated["share"] {
			return flow{}, errors.New("ambiguous stake attribute")
		}
		f.Wallet = fields["user"]
		f.Asset = fields["asset"]
		f.LP = fields["amount"]
		f.Shares = fields["share"]
		if f.Asset == "" || f.Wallet == "" {
			return flow{}, errors.New("missing stake identity")
		}
		if _, e := number(f.LP); e != nil {
			return flow{}, e
		}
		if _, e := number(f.Shares); e != nil {
			return flow{}, e
		}
	case "asset/claim_rewards":
		f.Wallet = fields["user"]
		if repeated["user"] || repeated["reward_amount"] {
			return flow{}, errors.New("ambiguous claim attribute")
		}
		f.Claim = fields["reward_amount"]
		if f.Wallet == "" {
			return flow{}, errors.New("missing claim identity")
		}
		if _, e := number(f.Claim); e != nil {
			return flow{}, e
		}
		if a := fields["assets"]; !repeated["assets"] && !strings.Contains(a, ",") && (strings.HasPrefix(a, "cw20:") || strings.HasPrefix(a, "native:")) {
			f.Asset = a
		}
	case "asset/update_rewards", "asset/update_rewards_callback", "asset/set_asset_reward_distribution", "asset/set_reward_distribution", "asset/update_reward_distribution":
	// Preserve repeated reward attributes in their original units and order.
	default:
		return flow{}, nil
	}
	return f, nil
}

// Advance projects at most one 1000-block batch from the earliest unfinished
// interval. Gaps are persisted. A later call retries the same missing range.
func Advance(ctx context.Context, conn *pgx.Conn, id int64) (bool, error) {
	var gap string
	var progressed bool
	err := pgx.BeginTxFunc(ctx, conn, pgx.TxOptions{IsoLevel: pgx.RepeatableRead}, func(tx pgx.Tx) error {
		var lo, hi, through int64
		e := tx.QueryRow(ctx, `SELECT lower_height,upper_height,through_height FROM tla_shadow.ranges
 WHERE incarnation=$1 AND through_height<upper_height ORDER BY lower_height LIMIT 1 FOR UPDATE`, id).Scan(&lo, &hi, &through)
		if errors.Is(e, pgx.ErrNoRows) {
			return nil
		}
		if e != nil {
			return e
		}
		mark := func(reason string) error {
			gap = reason
			_, e := tx.Exec(ctx, `UPDATE tla_shadow.ranges SET gap=$3 WHERE incarnation=$1 AND lower_height=$2`, id, lo, reason)
			return e
		}
		rows, e := tx.Query(ctx, `SELECT DISTINCT height,contract,lane,asset,coalesce(amp_denom,'') FROM tla_shadow.pools
 WHERE incarnation=$1 AND height IN ($2,$3) ORDER BY 1,2,3,4,5`, id, lo, hi)
		if e != nil {
			return e
		}
		type label struct{ Contract, Lane, Asset, Denom string }
		var old, newer []label
		registry := map[string]string{}
		listed := map[[2]string]bool{}
		for rows.Next() {
			var h int64
			var l label
			if e = rows.Scan(&h, &l.Contract, &l.Lane, &l.Asset, &l.Denom); e != nil {
				rows.Close()
				return e
			}
			if h == lo {
				old = append(old, l)
				registry[l.Contract] = l.Lane
				listed[[2]string{l.Contract, l.Asset}] = true
			} else {
				newer = append(newer, l)
			}
		}
		if e = rows.Err(); e != nil {
			return e
		}
		if len(old) == 0 || !slices.Equal(old, newer) {
			return mark("registry changed between observations")
		}
		upper := min(through+1000, hi)
		var n int64
		if e = tx.QueryRow(ctx, `SELECT count(DISTINCT height) FROM blocks WHERE incarnation_id=$1 AND height>$2 AND height<=$3 AND history_indexed`, id, through, upper).Scan(&n); e != nil {
			return e
		}
		if n != upper-through {
			return mark(fmt.Sprintf("archive incomplete in %d..%d", through+1, upper))
		}
		var contracts []string
		for addr := range registry {
			contracts = append(contracts, addr)
		}
		rows, e = tx.Query(ctx, `SELECT x.height,x.tx_index,x.event_index,x.contract,x.attributes,t.tx_hash,b.block_time,t.result_code
 FROM contract_events x JOIN blocks b USING(incarnation_id,block_month,height)
 LEFT JOIN transactions t USING(incarnation_id,block_month,height,tx_index)
 WHERE x.incarnation_id=$1 AND x.height>$2 AND x.height<=$3 AND x.contract=ANY($4)
 AND x.tx_index>=0 AND x.event_type='wasm' ORDER BY x.height,x.tx_index,x.event_index`, id, through, upper, contracts)
		if e != nil {
			return e
		}
		b := new(pgx.Batch)
		for rows.Next() {
			var h int64
			var i, j int
			var a string
			var attrs, hash []byte
			var at time.Time
			var code *int64
			if e = rows.Scan(&h, &i, &j, &a, &attrs, &hash, &at, &code); e != nil {
				rows.Close()
				return e
			}
			if code == nil {
				rows.Close()
				return mark(fmt.Sprintf("missing transaction at %d/%d", h, i))
			}
			if *code != 0 {
				continue
			}
			f, e := parse(attrs)
			if e != nil {
				rows.Close()
				return mark(fmt.Sprintf("%d/%d/%d: %v", h, i, j, e))
			}
			if f.Kind == "" {
				continue
			}
			if f.Asset != "" && !listed[[2]string{a, f.Asset}] {
				rows.Close()
				return mark(fmt.Sprintf("%d/%d/%d: asset absent from staking registry", h, i, j))
			}
			b.Queue(`INSERT INTO tla_shadow.flows VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,NULLIF($11,''),NULLIF($12,''),
 NULLIF($13,'')::numeric,NULLIF($14,'')::numeric,NULLIF($15,'')::numeric,$16) ON CONFLICT DO NOTHING`,
				id, h, i, j, at, hash, lo, registry[a], a, f.Kind, f.Wallet, f.Asset, f.LP, f.Shares, f.Claim, attrs)
		}
		if e = rows.Err(); e != nil {
			return e
		}
		if e = tx.SendBatch(ctx, b).Close(); e != nil {
			return e
		}
		_, e = tx.Exec(ctx, `UPDATE tla_shadow.ranges SET through_height=$3,gap='' WHERE incarnation=$1 AND lower_height=$2`, id, lo, upper)
		progressed = e == nil
		return e
	})
	if err == nil && gap != "" {
		err = errors.New(gap)
	}
	return progressed, err
}

func verified(ctx context.Context, tx pgx.Tx, id int64, s Checkpoint) ([]byte, error) {
	var valid bool
	e := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM blocks b JOIN incarnations i ON i.id=b.incarnation_id
 WHERE b.incarnation_id=$1 AND b.height=$2 AND b.block_hash=decode($3,'hex') AND i.chain_id='phoenix-1'
 AND abs(extract(epoch FROM (b.block_time-$4::timestamptz)))<0.001)`, id, s.Height, s.Hash, s.Time).Scan(&valid)
	if e != nil {
		return nil, e
	}
	if !valid {
		return nil, errors.New("checkpoint block unavailable or mismatched")
	}
	raw, e := json.Marshal(s)
	if e != nil {
		return nil, e
	}
	return raw, nil
}

// Baseline preserves independently verified reference state. It does not
// create an event interval or move the forward import cursor.
func Baseline(ctx context.Context, conn *pgx.Conn, id int64, s Checkpoint) error {
	if e := s.Validate(); e != nil {
		return e
	}
	return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		raw, e := verified(ctx, tx, id, s)
		if e != nil {
			return e
		}
		_, e = tx.Exec(ctx, "INSERT INTO tla_shadow.baselines VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING", id, s.Height, s.Time, raw)
		if e != nil {
			return e
		}
		var same bool
		if e = tx.QueryRow(ctx, "SELECT observation=$3::jsonb FROM tla_shadow.baselines WHERE incarnation=$1 AND height=$2", id, s.Height, raw).Scan(&same); e != nil {
			return e
		}
		if !same {
			return errors.New("conflicting baseline")
		}
		return nil
	})
}
