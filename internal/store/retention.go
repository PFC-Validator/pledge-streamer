package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

var historyTables = []string{"contract_events", "message_paths", "state_baselines"}
var partitionTables = append([]string{"blocks", "transactions", "messages", "account_activity", "transfers"}, historyTables...)

func utcMonth(value time.Time) time.Time {
	year, month, _ := value.UTC().Date()
	return time.Date(year, month, 1, 0, 0, 0, 0, time.UTC)
}

func lockPartitions(ctx context.Context, tx pgx.Tx, shared bool) error {
	if shared {
		_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock_shared($1)`, partitionLock)
		return err
	}
	_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, partitionLock)
	return err
}

type rowQuerier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func checkFloor(ctx context.Context, runner rowQuerier, months map[time.Time]struct{}) error {
	var floor *time.Time
	if err := runner.QueryRow(ctx, `SELECT first_keep_month FROM archive_retention WHERE singleton`).Scan(&floor); err != nil {
		return err
	}
	if floor == nil {
		return nil
	}
	for month := range months {
		if month.Before(*floor) {
			return fmt.Errorf("%w: %s precedes %s", ErrExpired, month.Format("2006-01"), floor.Format("2006-01"))
		}
	}
	return nil
}

func missingMonths(ctx context.Context, runner querier, want map[time.Time]struct{}) ([]time.Time, error) {
	rows, err := runner.Query(ctx, `SELECT month FROM archive_partition_months`)
	if err != nil {
		return nil, err
	}
	months, err := pgx.CollectRows(rows, pgx.RowTo[time.Time])
	if err != nil {
		return nil, err
	}
	present := make(map[string]bool, len(months))
	for _, month := range months {
		present[month.Format("2006-01")] = true
	}
	var missing []time.Time
	for month := range want {
		if !present[month.Format("2006-01")] {
			missing = append(missing, month)
		}
	}
	slices.SortFunc(missing, time.Time.Compare)
	return missing, nil
}

func (s *Store) ensurePartitions(ctx context.Context, months map[time.Time]struct{}) error {
	missing, err := missingMonths(ctx, s.pool, months)
	if err != nil || len(missing) == 0 {
		return err
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := lockPartitions(ctx, tx, false); err != nil {
			return err
		}
		if err := checkFloor(ctx, tx, months); err != nil {
			return err
		}
		return makeMissingPartitions(ctx, tx, months)
	})
}

func makeMissingPartitions(ctx context.Context, tx pgx.Tx, want map[time.Time]struct{}) error {
	months, err := missingMonths(ctx, tx, want)
	if err != nil {
		return err
	}
	for _, month := range months {
		for _, table := range partitionTables {
			if err := makePartition(ctx, tx, table, month); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, `INSERT INTO archive_partition_months VALUES ($1)`, month); err != nil {
			return err
		}
	}
	return nil
}

func makePartition(ctx context.Context, tx pgx.Tx, table string, month time.Time) error {
	name := partitionName(table, month)
	statement := fmt.Sprintf("CREATE TABLE %s PARTITION OF %s FOR VALUES FROM ('%s') TO ('%s')",
		name, pgx.Identifier{table}.Sanitize(), month.Format(time.DateOnly), month.AddDate(0, 1, 0).Format(time.DateOnly))
	if _, err := tx.Exec(ctx, statement); err != nil {
		return fmt.Errorf("create partition %s: %w", name, err)
	}
	if err := addMonthForeignKey(ctx, tx, table, month); err != nil {
		return fmt.Errorf("set foreign key for partition %s: %w", name, err)
	}
	return nil
}

func addHistoryPartitions(ctx context.Context, tx pgx.Tx) error {
	rows, err := tx.Query(ctx, "SELECT month FROM archive_partition_months ORDER BY month")
	if err != nil {
		return err
	}
	months, err := pgx.CollectRows(rows, pgx.RowTo[time.Time])
	if err != nil {
		return err
	}
	for _, month := range months {
		for _, table := range historyTables {
			if err := makePartition(ctx, tx, table, month); err != nil {
				return err
			}
		}
	}
	return nil
}

// Matching UTC month bounds guarantee the referenced row lives in the same
// month. Leaf-to-leaf keys let retention drop one month without cross-month
// foreign-key dependencies on the expired partitions.
func addMonthForeignKey(ctx context.Context, tx pgx.Tx, table string, month time.Time) error {
	var parent, columns string
	switch table {
	case "transactions", "contract_events", "state_baselines":
		parent, columns = "blocks", "incarnation_id, block_month, height"
	case "messages", "account_activity", "transfers", "message_paths":
		parent, columns = "transactions", "incarnation_id, block_month, height, tx_index"
	default:
		return nil
	}
	statement := fmt.Sprintf("ALTER TABLE %s ADD FOREIGN KEY (%s) REFERENCES %s",
		partitionName(table, month), columns, partitionName(parent, month))
	_, err := tx.Exec(ctx, statement)
	return err
}

func partitionName(table string, month time.Time) string {
	return pgx.Identifier{table + "_" + month.Format("200601")}.Sanitize()
}

// Maintain pre-creates this month and the next two months, then expires whole UTC
// months outside the window. The persisted floor prevents accidental recreation.
func (s *Store) Maintain(ctx context.Context, now time.Time, retainMonths int) error {
	if retainMonths < 1 || retainMonths > 1200 {
		return errors.New("retention months must be between 1 and 1200")
	}
	month := utcMonth(now)
	if month.Year() < 102 || month.Year() > 9998 {
		return errors.New("maintenance date out of range")
	}
	keepMonth := month.AddDate(0, -retainMonths, 0)
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '5s'`); err != nil {
			return err
		}
		if err := lockPartitions(ctx, tx, false); err != nil {
			return err
		}
		var floor time.Time
		if err := tx.QueryRow(ctx, `UPDATE archive_retention
			SET first_keep_month = GREATEST(first_keep_month, $1)
			WHERE singleton RETURNING first_keep_month`, keepMonth).Scan(&floor); err != nil {
			return err
		}
		upcoming := make(map[time.Time]struct{}, 3)
		for i := range 3 {
			target := month.AddDate(0, i, 0)
			if !target.Before(floor) {
				upcoming[target] = struct{}{}
			}
		}
		if err := makeMissingPartitions(ctx, tx, upcoming); err != nil {
			return err
		}

		rows, err := tx.Query(ctx, `SELECT month FROM archive_partition_months WHERE month < $1 ORDER BY month`, floor)
		if err != nil {
			return err
		}
		expired, err := pgx.CollectRows(rows, pgx.RowTo[time.Time])
		if err != nil {
			return err
		}
		if len(expired) == 0 {
			// Upgraded installations can still have graph data from a prior expiration.
			return trimGraph(ctx, tx)
		}
		for _, item := range expired {
			for i := len(partitionTables) - 1; i >= 0; i-- {
				name := partitionName(partitionTables[i], item)
				if _, err := tx.Exec(ctx, "DROP TABLE "+name); err != nil {
					return fmt.Errorf("drop partition %s: %w", name, err)
				}
			}
		}
		if _, err := tx.Exec(ctx, `DELETE FROM archive_partition_months WHERE month < $1`, floor); err != nil {
			return err
		}

		// Updating range keys follows deletion to avoid duplicates when an incarnation's
		// entire oldest range expired. Block time increases with chain height.
		if _, err := tx.Exec(ctx, `CREATE TEMP TABLE archive_first_kept ON COMMIT DROP AS
			SELECT l.id AS incarnation_id,
				(SELECT height FROM blocks b WHERE b.incarnation_id = l.id ORDER BY height LIMIT 1) AS height
			FROM incarnations l;
			DELETE FROM coverage_ranges c WHERE NOT EXISTS
				(SELECT 1 FROM archive_first_kept k WHERE k.incarnation_id = c.incarnation_id AND k.height <= c.end_height);
			UPDATE coverage_ranges c SET start_height = k.height FROM archive_first_kept k
				WHERE c.incarnation_id = k.incarnation_id AND c.start_height < k.height`); err != nil {
			return fmt.Errorf("trim retained coverage: %w", err)
		}
		return trimGraph(ctx, tx)
	})
}

// trimGraph runs under the exclusive archive_retention row lock, in the
// same transaction as the partition drops. No AGE dependency is required
// for archives where the projector has never run.
func trimGraph(ctx context.Context, tx pgx.Tx) error {
	var installed bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass('readnode_graph') IS NOT NULL`).Scan(&installed); err != nil || !installed {
		return err
	}
	// Old projector schemas have no resume column. The JSON lookup treats
	// that case the same as an idle projector. Zero means no coverage left.
	rows, err := tx.Query(ctx, `WITH retained AS (
 SELECT incarnation_id,min(start_height) AS first FROM coverage_ranges GROUP BY incarnation_id)
 SELECT g.incarnation_id, i.incarnation, coalesce(r.first,0), pending.first IS NOT NULL
 FROM readnode_graph g JOIN incarnations i ON i.id=g.incarnation_id
 LEFT JOIN retained r USING (incarnation_id)
 CROSS JOIN LATERAL (SELECT (to_jsonb(g)->'resume'->>'First')::bigint AS first) pending
 WHERE (lower(g.delivered) IS NOT NULL AND (r.first IS NULL OR lower(g.delivered)<r.first))
 OR (pending.first IS NOT NULL AND (r.first IS NULL OR pending.first<r.first))`)
	if err != nil {
		return err
	}
	type trim struct {
		ID, Incarnation, First int64
		InProgress             bool
	}
	work, err := pgx.CollectRows(rows, pgx.RowToStructByPos[trim])
	if err != nil || len(work) == 0 {
		return err
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('search_path',current_setting('search_path')||',ag_catalog',true)`); err != nil {
		return err
	}
	for _, item := range work {
		params := fmt.Sprintf(`{"inc":%d,"first":%d}`, item.Incarnation, item.First)
		for _, q := range []string{
			`SELECT * FROM cypher('pledge',$$
    MATCH (s:Account)-[e:TRANSFERRED]->()
    WHERE s.incarnation=$inc AND ($first=0 OR e.height<$first) DELETE e
    $$,$1) AS (n agtype)`,
			`SELECT * FROM cypher('pledge',$$
    MATCH (t:Tx) WHERE t.incarnation=$inc AND ($first=0 OR t.height<$first) DETACH DELETE t
    $$,$1) AS (n agtype)`,
			`SELECT * FROM cypher('pledge',$$
    MATCH (a:Account) WHERE a.incarnation=$inc AND NOT EXISTS((a)-[]-()) DELETE a
    $$,$1) AS (n agtype)`,
		} {
			if _, err := tx.Exec(ctx, q, params); err != nil {
				return fmt.Errorf("expire graph incarnation %d: %w", item.Incarnation, err)
			}
		}
		if _, err := tx.Exec(ctx, `UPDATE readnode_graph SET delivered=CASE WHEN $2::bigint=0 THEN '{}'::int8multirange
   ELSE delivered * int8multirange(int8range($2,NULL)) END WHERE incarnation_id=$1`, item.ID, item.First); err != nil {
			return err
		}
		if item.InProgress {
			// Reproject the retained part of a partial interval with idempotent MERGE.
			if _, err := tx.Exec(ctx, `UPDATE readnode_graph SET resume=NULL WHERE incarnation_id=$1`, item.ID); err != nil {
				return err
			}
		}
	}
	return nil
}
