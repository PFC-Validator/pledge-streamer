// Command archive-retention maintains one Terra or Pledge archive. Without -apply
// the command inspects only metadata and never creates or drops partitions.
package main

import (
	"context"
	_ "embed"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/archiveidentity"
	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"github.com/jackc/pgx/v5"
)

const months = 48
const batchSize = 2000

//go:embed prune.sql
var pruneSQL string

//go:embed prune_receipts.sql
var pruneReceiptsSQL string

func main() {
	apply := flag.Bool("apply", false, "expire data older than 48 complete UTC months plus the current month")
	pin := archiveidentity.Bind(flag.CommandLine)
	flag.Parse()
	if flag.NArg() != 0 || os.Getenv("DATABASE_URL") == "" {
		log.Fatal("usage: set DATABASE_URL and run archive-retention [-apply] --anchor-height N --anchor-hash HEX [lane flags]")
	}
	lane, err := archiveidentity.Resolve(*pin)
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 20*time.Minute)
	defer cancel()
	db, err := store.Open(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal("failed to open archive database")
	}
	err = maintain(ctx, db, *apply, lane)
	db.Close()
	if err != nil {
		log.Fatal(err)
	}
}

func firstKeep(now time.Time) time.Time {
	y, m, _ := now.UTC().Date()
	return time.Date(y, m-months, 1, 0, 0, 0, 0, time.UTC)
}

func maintain(ctx context.Context, db *store.Store, apply bool, lane store.Lane) error {
	pool := db.Pool()
	var now time.Time
	var current *time.Time
	var version int
	var matches, changes, aggregators, receipts bool
	err := pool.QueryRow(ctx, `SELECT now(), first_keep_month,
        (SELECT max(version) FROM archive_schema_migrations),
        EXISTS (SELECT 1 FROM lane_details WHERE singleton AND slug=$1)
        AND COALESCE((SELECT bool_and(chain_id=$2) FROM incarnations),false),
        to_regclass('readnode_changes') IS NOT NULL,
        to_regclass('archive_aggregators') IS NOT NULL,
        to_regclass('archive_receipts') IS NOT NULL
        FROM archive_retention WHERE singleton`, lane.Slug, lane.ChainID).Scan(&now, &current, &version, &matches, &changes, &aggregators, &receipts)
	if err != nil {
		return fmt.Errorf("inspect migrated archive: %w", err)
	}
	if version != store.SchemaVersion || !matches {
		return fmt.Errorf("expected a migrated version %d archive matching the configured lane and chain across all incarnations", store.SchemaVersion)
	}
	if aggregators != receipts {
		return errors.New("incomplete summary schema")
	}
	keep := firstKeep(now)
	if current != nil && current.After(keep) {
		return fmt.Errorf("existing floor %s is newer than %s, restore or refill missing history before switching retention", current.Format(time.DateOnly), keep.Format(time.DateOnly))
	}
	// Partition drops apply across all incarnations. For pinned jobs, ensure
	// the intended incarnation has a retained, covered live tip of its own.
	if lane.AnchorHeight > 0 {
		var covered bool
		err = pool.QueryRow(ctx, `SELECT EXISTS (
           SELECT 1 FROM incarnations i JOIN live_cursors c ON c.incarnation_id=i.id
           JOIN blocks b ON b.incarnation_id=i.id AND b.height=c.next_height-1
           JOIN coverage_ranges r ON r.incarnation_id=i.id AND b.height BETWEEN r.start_height AND r.end_height
           WHERE i.incarnation=$1 AND i.anchor_height=$2 AND i.anchor_hash=decode($3,'hex') AND b.block_month >= $4)`,
			lane.Incarnation, lane.AnchorHeight, lane.AnchorHash, keep).Scan(&covered)
		if err != nil {
			return fmt.Errorf("inspect pinned archive: %w", err)
		}
		if !covered {
			return errors.New("expected verified archive anchor and retained live cursor with coverage")
		}
	} else {
		return errors.New("retention requires an explicit archive anchor")
	}
	var expired int
	var retained, stale bool
	err = pool.QueryRow(ctx, `SELECT
        (SELECT count(*) FROM archive_partition_months WHERE month < $1),
        EXISTS (SELECT 1 FROM blocks WHERE block_month >= $1),
        EXISTS (SELECT 1 FROM live_cursors c WHERE EXISTS
           (SELECT 1 FROM blocks b WHERE b.incarnation_id=c.incarnation_id
           AND b.block_month < $1 AND b.height >= c.next_height - 1))`, keep).Scan(&expired, &retained, &stale)
	if err != nil {
		return fmt.Errorf("inspect retention window: %w", err)
	}
	log.Printf("lane=%s chain_id=%s apply=%t first_keep_month=%s months_to_drop=%d readnode_changes=%t archive_receipts=%t", lane.Slug, lane.ChainID, apply, keep.Format(time.DateOnly), expired, changes, receipts)
	if !retained || stale {
		return errors.New("refusing maintenance without retained blocks or with a live cursor in the expired range")
	}
	if !apply {
		return nil
	}
	if err := db.Maintain(ctx, now, months); err != nil {
		return fmt.Errorf("maintain archive: %w", err)
	}
	if receipts {
		var total int64
		for {
			var count int64
			if err := pool.QueryRow(ctx, pruneReceiptsSQL, batchSize).Scan(&count); err != nil {
				return fmt.Errorf("partitions maintained, retry summary retention: %w", err)
			}
			total += count
			if count < batchSize {
				break
			}
		}
		log.Printf("summary_receipts_pruned=%d", total)
	}
	if !changes {
		return nil
	}
	// Captures can only be inserted from an archived block. After maintenance
	// commits, the persisted floor prevents expired data from reappearing.
	// Recompute on every run so interrupted cleanups resume even without DDL.
	rows, err := pool.Query(ctx, "SELECT id FROM incarnations")
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return err
	}
	for _, id := range ids {
		var total int64
		for {
			result, err := pool.Exec(ctx, pruneSQL, id, batchSize)
			if err != nil {
				return fmt.Errorf("partitions maintained, retry capture cleanup for incarnation %d: %w", id, err)
			}
			total += result.RowsAffected()
			if result.RowsAffected() < batchSize {
				break
			}
		}
		log.Printf("incarnation=%d changes_pruned=%d", id, total)
	}
	return nil
}
