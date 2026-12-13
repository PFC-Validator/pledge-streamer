package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"github.com/PFC-Validator/pledge-streamer/rollup"
	"github.com/jackc/pgx/v5"
)

func TestFirstKeep(t *testing.T) {
	// March locally is still February in UTC. Retain February 2024 in full.
	now := time.Date(2028, 3, 1, 0, 0, 0, 0, time.FixedZone("UTC+1", 3600))
	if got := firstKeep(now); !got.Equal(time.Date(2024, 2, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatal(got)
	}
}

func TestMaintain(t *testing.T) {
	dsn := os.Getenv("PLEDGE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set PLEDGE_TEST_DATABASE_URL for PostgreSQL test")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)
	schema := fmt.Sprintf("retention_test_%d", time.Now().UnixNano())
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE")
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	query := u.Query()
	query.Set("search_path", schema)
	u.RawQuery = query.Encode()
	s, err := store.Open(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	lane := store.Lane{Slug: "phoenix-1", ChainID: "phoenix-1", Incarnation: 1, AnchorHeight: 1, AnchorHash: strings.Repeat("a", 64)}
	if err := maintain(ctx, s, true, lane); err == nil {
		t.Fatal("accepted a database without incarnations")
	}
	id, err := s.EnsureLane(ctx, lane)
	if err != nil {
		t.Fatal(err)
	}
	var now time.Time
	if err := s.Pool().QueryRow(ctx, "SELECT now()").Scan(&now); err != nil {
		t.Fatal(err)
	}
	keep := firstKeep(now)
	before := store.Block{Height: 1, Time: keep.Add(-time.Second), Hash: strings.Repeat("a", 64),
		Header: json.RawMessage(`{"chain_id":"phoenix-1"}`), Results: json.RawMessage(`{"txs_results":null}`)}
	after := before
	after.Height, after.Time, after.Hash, after.ParentHash = 2, keep, strings.Repeat("b", 64), before.Hash
	if err := s.WriteBlocks(ctx, id, []store.Block{before, after}); err != nil {
		t.Fatal(err)
	}
	if err := maintain(ctx, s, true, lane); err == nil {
		t.Fatal("accepted missing cursor")
	}
	if _, err := s.LiveNext(ctx, id, 1); err != nil {
		t.Fatal(err)
	}
	if err := maintain(ctx, s, true, lane); err == nil {
		t.Fatal("accepted an expired cursor")
	}
	if err := s.AdvanceLive(ctx, id, 3); err != nil {
		t.Fatal(err)
	}
	exec := func(stmt string, args ...any) {
		t.Helper()
		if _, err := s.Pool().Exec(ctx, stmt, args...); err != nil {
			t.Fatal(err)
		}
	}
	legacy := store.Lane{Slug: "phoenix-1", ChainID: "phoenix-1"}
	if err := maintain(ctx, s, false, legacy); err == nil {
		t.Fatal("accepted unpinned archive")
	}
	wrong := lane
	wrong.AnchorHash = strings.Repeat("f", 64)
	if err := maintain(ctx, s, true, wrong); err == nil {
		t.Fatal("accepted wrong anchor")
	}
	wrong = lane
	wrong.Incarnation = 2
	if err := maintain(ctx, s, true, wrong); err == nil {
		t.Fatal("accepted wrong incarnation")
	}
	exec(`CREATE TABLE readnode_changes(incarnation_id bigint,height bigint,profile text,PRIMARY KEY(incarnation_id,height,profile))`)
	expired := `INSERT INTO readnode_changes SELECT $1,1,p::text FROM generate_series(1,$2::int) p`
	exec(rollup.Schema)
	exec(`INSERT INTO archive_aggregators
  (incarnation_id,name,version,code_sha256,start_height,next_height,receipt_from)
  VALUES($1,'bank',1,repeat('b',64),1,$2,$2)`, id, batchSize+3)
	exec(`INSERT INTO archive_receipts
  (incarnation_id,name,version,from_height,through_height,block_hash,code_sha256,input_sha256,receipt_id,summary,block_month)
  SELECT $1,'bank',1,h,h,repeat('a',64),repeat('b',64),repeat('c',64),lpad(h::text,64,'0'),'{}',
     CASE WHEN h=$2 THEN $3::date ELSE $3::date - 1 END
  FROM generate_series(1,$2::integer) h`, id, batchSize+2, keep)
	checkReceipts := func(want int64) {
		t.Helper()
		var expired, count int64
		if err := s.Pool().QueryRow(ctx, `SELECT expired_through,(SELECT count(*) FROM archive_receipts) FROM archive_aggregators`).Scan(&expired, &count); err != nil || expired != want || count != batchSize+2-want {
			t.Fatal(expired, count, err)
		}
	}
	exec(expired, id, batchSize+1)
	exec("INSERT INTO readnode_changes VALUES ($1,2,'bank')", id)
	if err := maintain(ctx, s, false, lane); err != nil {
		t.Fatal(err)
	}
	check := func(first, count int64) {
		t.Helper()
		coverage, err := s.Coverage(ctx, id)
		if err != nil || len(coverage) != 1 || coverage[0] != (store.Range{Start: first, End: 2}) {
			t.Fatalf("coverage=%v error=%v", coverage, err)
		}
		var n int64
		if err := s.Pool().QueryRow(ctx, "SELECT count(*) FROM readnode_changes").Scan(&n); err != nil || n != count {
			t.Fatalf("changes=%d error=%v", n, err)
		}
		if next, err := s.LiveNext(ctx, id, 1); err != nil || next != 3 {
			t.Fatalf("cursor=%d error=%v", next, err)
		}
	}
	check(1, batchSize+2)
	checkReceipts(0)
	if err := maintain(ctx, s, true, lane); err != nil {
		t.Fatal(err)
	}
	check(2, 1)
	checkReceipts(batchSize + 1)
	if err := s.WriteBlocks(ctx, id, []store.Block{before}); !errors.Is(err, store.ErrExpired) {
		t.Fatalf("expired insert: %v", err)
	}
	// Simulate interruption after the DDL committed but before cleanup.
	exec(expired, id, 1)
	if err := maintain(ctx, s, true, lane); err != nil {
		t.Fatal(err)
	}
	check(2, 1)
	checkReceipts(batchSize + 1)
	exec("DROP TABLE readnode_changes")
	if err := maintain(ctx, s, true, lane); err != nil {
		t.Fatalf("backend-only database: %v", err)
	}
	exec("UPDATE archive_retention SET first_keep_month=$1", keep.AddDate(0, 1, 0))
	if err := maintain(ctx, s, true, lane); err == nil {
		t.Fatal("ignored a shorter retention window")
	}
	exec("UPDATE archive_retention SET first_keep_month=NULL")
	exec("UPDATE incarnations SET chain_id='other'")
	if err := maintain(ctx, s, true, lane); err == nil {
		t.Fatal("accepted a different chain")
	}
	exec("UPDATE lane_details SET slug='pledge-1'")
	exec("UPDATE incarnations SET chain_id='pledgeway-rehearsal-1'")
	if err := maintain(ctx, s, false, legacy); err == nil {
		t.Fatal("legacy defaults accepted Pledge")
	}
	lane.Slug, lane.ChainID = "pledge-1", "pledgeway-rehearsal-1"
	if err := maintain(ctx, s, false, lane); err != nil {
		t.Fatalf("pinned Pledge job: %v", err)
	}
	lane.Slug = "pledge-2"
	if err := maintain(ctx, s, true, lane); err == nil {
		t.Fatal("accepted wrong Pledge lane on shared chain ID")
	}
}
