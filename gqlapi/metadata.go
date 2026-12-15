package gqlapi

import (
	"context"
	"errors"
	"math"
	"time"
)

const archiveFields = `
 """Read the local incarnation. Page through inclusive coverage ranges with nextAfter (default limit 20, max 100)."""
 archive(after: Int, limit: Int): Archive!
 """One half-open RFC3339 interval [from, until), up to 24 hours. Only COMPLETE totals describe the whole window."""
 archiveSummary(from: String!, until: String!): ArchiveSummary!
`

const archiveTypes = `
type Archive {
 slug: String!
 chainId: String!
 incarnation: Int!
 anchorHeight: Int!
 anchorHash: String!
 """Next requested live height. Independent of backfills and stored coverage."""
 liveNextHeight: Int
 """Earliest permitted UTC month as YYYY-MM-DD. A retention policy, not proof of data."""
 firstKeepMonth: String
 firstHeight: Int
 lastHeight: Int
 coverage: [ArchiveRange!]!
 """Internal holes immediately preceding ranges on this page. Never infers missing prefixes or tails."""
 gaps: [ArchiveRange!]!
 nextAfter: Int
}
type ArchiveRange { startHeight: Int!, endHeight: Int! }
type ArchiveSummary {
 from: String!
 until: String!
 """COMPLETE includes verified empty windows. PARTIAL counts only archived blocks. MISSING and PRUNED return null counts."""
 status: String!
 firstHeight: Int
 lastHeight: Int
 blocks: Int
 transactions: Int
 succeeded: Int
 failed: Int
 gasWanted: String
 gasUsed: String
}
`

type archiveRange struct{ StartHeight, EndHeight int32 }
type archiveMetadata struct {
	Slug, ChainID, AnchorHash                          string
	Incarnation, AnchorHeight                          int32
	LiveNextHeight, FirstHeight, LastHeight, NextAfter *int32
	FirstKeepMonth                                     *string
	Coverage, Gaps                                     []archiveRange
}

const archiveMetadataSQL = `
SELECT l.slug,i.chain_id,i.incarnation,i.anchor_height,upper(encode(i.anchor_hash,'hex')),
       c.next_height,to_char(r.first_keep_month,'YYYY-MM-DD'),
       (SELECT start_height FROM coverage_ranges WHERE incarnation_id=i.id ORDER BY start_height LIMIT 1),
       (SELECT end_height FROM coverage_ranges WHERE incarnation_id=i.id ORDER BY start_height DESC LIMIT 1),
       (SELECT end_height FROM coverage_ranges WHERE incarnation_id=i.id AND start_height <= $2 ORDER BY start_height DESC LIMIT 1),
       page.start_height,page.end_height
FROM incarnations i
CROSS JOIN lane_details l
CROSS JOIN archive_retention r
LEFT JOIN live_cursors c ON c.incarnation_id=i.id
LEFT JOIN LATERAL (
    SELECT start_height,end_height FROM coverage_ranges
    WHERE incarnation_id=i.id AND start_height>$2 ORDER BY start_height LIMIT $3
) page ON true
WHERE i.id=$1 ORDER BY page.start_height`

func (r *QueryResolver) Archive(ctx context.Context, args struct{ After, Limit *int32 }) (archiveMetadata, error) {
	var a archiveMetadata
	n, err := pageSize(args.Limit)
	if err != nil {
		return a, err
	}
	var after int32
	if args.After != nil {
		after = *args.After
		if after < 0 {
			return a, errors.New("after cannot be negative")
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	rows, err := readPage(ctx, r.db, archiveMetadataSQL, r.id, after, n+1)
	if err != nil {
		return a, errArchive
	}
	defer rows.Close()
	a.Coverage = make([]archiveRange, 0, n)
	a.Gaps = []archiveRange{}
	var previous *int32
	found := false
	for rows.Next() {
		if err := chargeRead(ctx, rows); err != nil {
			return archiveMetadata{}, err
		}
		var start, end, prior *int32
		if rows.Scan(&a.Slug, &a.ChainID, &a.Incarnation, &a.AnchorHeight, &a.AnchorHash, &a.LiveNextHeight, &a.FirstKeepMonth, &a.FirstHeight, &a.LastHeight, &prior, &start, &end) != nil {
			return archiveMetadata{}, errArchive
		}
		found = true
		if start == nil {
			continue
		}
		if len(a.Coverage) == int(n) {
			a.NextAfter = &a.Coverage[n-1].StartHeight
			continue
		}
		if previous == nil {
			previous = prior
		}
		if previous != nil && *previous < *start-1 {
			a.Gaps = append(a.Gaps, archiveRange{*previous + 1, *start - 1})
		}
		a.Coverage = append(a.Coverage, archiveRange{*start, *end})
		previous = end
	}
	if rows.Err() != nil || !found {
		return archiveMetadata{}, errArchive
	}
	return a, nil
}

type archiveSummary struct {
	From, Until, Status                     string
	FirstHeight, LastHeight                 *int32
	Blocks, Transactions, Succeeded, Failed *int32
	GasWanted, GasUsed                      *string
}

// One statement keeps the retention boundary, coverage and aggregates on one
// MVCC snapshot. Both partitioned tables have explicit UTC month constraints.
// Group each block's transactions before summing to include empty blocks once.
// Adjacent timestamps bound the interval, including windows between blocks.
// With no boundary within a day we conservatively leave completeness unknown.
const archiveSummarySQL = `
WITH bounds AS (
 SELECT
   (SELECT height FROM blocks WHERE incarnation_id=$1 AND block_month BETWEEN $6 AND $4
      AND block_time <= $2 AND block_time >= $2::timestamptz - interval '24 hours'
      ORDER BY block_time DESC LIMIT 1) AS lo,
   (SELECT height FROM blocks WHERE incarnation_id=$1 AND block_month BETWEEN $5 AND $7
      AND block_time >= $3 AND block_time <= $3::timestamptz + interval '24 hours'
      ORDER BY block_time LIMIT 1) AS hi
), totals AS (
 SELECT min(b.height) first_height, max(b.height) last_height, count(*) blocks,
        coalesce(sum(tx.succeeded),0) succeeded,coalesce(sum(tx.failed),0) failed,
        coalesce(sum(tx.wanted),0)::text wanted,coalesce(sum(tx.used),0)::text used
 FROM blocks b CROSS JOIN LATERAL (
   SELECT count(*) FILTER (WHERE t.result_code=0) succeeded,
          count(*) FILTER (WHERE t.result_code<>0) failed,
          sum(t.gas_wanted) wanted,sum(t.gas_used) used
   FROM transactions t
   WHERE t.incarnation_id=$1 AND t.block_month BETWEEN $4 AND $5
     AND t.block_month=b.block_month AND t.height=b.height
 ) tx
 WHERE b.incarnation_id=$1 AND b.block_month BETWEEN $4 AND $5
   AND b.block_time >= $2 AND b.block_time < $3
)
SELECT r.first_keep_month,
       EXISTS (SELECT 1 FROM coverage_ranges c
               WHERE c.incarnation_id=$1 AND c.start_height<=bounds.lo AND c.end_height>=bounds.hi),
       totals.*
FROM archive_retention r CROSS JOIN bounds CROSS JOIN totals
WHERE r.singleton AND EXISTS (SELECT 1 FROM incarnations WHERE id=$1)`

func (r *QueryResolver) ArchiveSummary(ctx context.Context, args struct{ From, Until string }) (archiveSummary, error) {
	var a archiveSummary
	start, e1 := time.Parse(time.RFC3339Nano, args.From)
	end, e2 := time.Parse(time.RFC3339Nano, args.Until)
	if e1 != nil || e2 != nil || !start.Before(end) || end.Sub(start) > 24*time.Hour || start.UTC().Year() < 2 || end.UTC().Year() > 9998 {
		return a, errors.New("expected increasing RFC3339 times no more than 24 hours apart")
	}
	a.From, a.Until = start.UTC().Format(time.RFC3339Nano), end.UTC().Format(time.RFC3339Nano)
	// PostgreSQL stores microsecond timestamps. Round both boundaries up
	// so the half-open interval selects exactly the stored instants it covers.
	ceil := func(t time.Time) time.Time {
		return t.UTC().Add(time.Microsecond - time.Nanosecond).Truncate(time.Microsecond)
	}
	month := func(t time.Time) time.Time { return time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC) }
	from, to := ceil(start), ceil(end)
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var floor *time.Time
	var full bool
	var blocks, success, failed int32
	var wanted, used string
	err := readOne(ctx, r.db, archiveSummarySQL, r.id, from, to, month(from), month(to.Add(-time.Microsecond)), month(from.Add(-24*time.Hour)), month(to.Add(24*time.Hour))).Scan(
		queryRow{ctx, []any{&floor, &full, &a.FirstHeight, &a.LastHeight, &blocks, &success, &failed, &wanted, &used}})
	if err != nil {
		return archiveSummary{}, errArchive
	}
	switch {
	case floor != nil && !end.After(*floor):
		a.Status = "PRUNED"
		return a, nil
	case full && (floor == nil || !start.Before(*floor)):
		a.Status = "COMPLETE"
	case blocks == 0:
		a.Status = "MISSING"
		return a, nil
	default:
		a.Status = "PARTIAL"
	}
	if success > math.MaxInt32-failed {
		return archiveSummary{}, errors.New("transaction count exceeds GraphQL Int, request a shorter window")
	}
	txs := success + failed
	a.Blocks, a.Transactions, a.Succeeded, a.Failed = &blocks, &txs, &success, &failed
	a.GasWanted, a.GasUsed = &wanted, &used
	return a, nil
}
