package store

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func seedLegacyArchive(t *testing.T, s *Store, ctx context.Context) {
	t.Helper()
	if _, err := s.pool.Exec(ctx, sharedArchiveSchema); err != nil {
		t.Fatal(err)
	}
	if _, err := s.pool.Exec(ctx, `
		CREATE TABLE archive_schema_migrations (version integer PRIMARY KEY);
		INSERT INTO archive_schema_migrations VALUES (1);
		INSERT INTO lanes (slug, incarnation, chain_id, anchor_height, anchor_hash)
			VALUES ('pledge-2', 1, 'shared-chain', 10, decode(repeat('a',64),'hex')),
			       ('pledge-2', 2, 'shared-chain', 10, decode(repeat('d',64),'hex'));
		INSERT INTO live_cursors VALUES (1, 11);
		INSERT INTO coverage_ranges VALUES (1, 10, 10);
		INSERT INTO archive_partition_months VALUES ('2024-01-01');
		CREATE TABLE blocks_202401 PARTITION OF blocks FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');
		CREATE TABLE transactions_202401 PARTITION OF transactions FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');
		ALTER TABLE transactions_202401 ADD FOREIGN KEY (lane_id, block_month, height) REFERENCES blocks_202401;
		CREATE TABLE messages_202401 PARTITION OF messages FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');
		CREATE TABLE account_activity_202401 PARTITION OF account_activity FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');
		CREATE TABLE transfers_202401 PARTITION OF transfers FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');
		ALTER TABLE messages_202401 ADD FOREIGN KEY (lane_id, block_month, height, tx_index) REFERENCES transactions_202401;
		ALTER TABLE account_activity_202401 ADD FOREIGN KEY (lane_id, block_month, height, tx_index) REFERENCES transactions_202401;
		ALTER TABLE transfers_202401 ADD FOREIGN KEY (lane_id, block_month, height, tx_index) REFERENCES transactions_202401;
		INSERT INTO blocks (lane_id, block_month, height, block_time, block_hash, header, block_results)
			VALUES (1,'2024-01-01',10,'2024-01-02T00:00:00Z', decode(repeat('a',64),'hex'), '{}', '{}');
		INSERT INTO transactions VALUES (1,'2024-01-01',10,0,decode(repeat('b',64),'hex'), decode('0a00','hex'),0,0,0,'');
		INSERT INTO messages (lane_id,block_month,height,tx_index,message_index,type_url)
			VALUES (1,'2024-01-01',10,0,0,'/fixture.Message')`); err != nil {
		t.Fatal(err)
	}
}

func TestMigrateArchiveWithOneLane(t *testing.T) {
	s, ctx := integrationStore(t)
	seedLegacyArchive(t, s, ctx)
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	for incarnation, anchor := range map[int]string{1: "a", 2: "d"} {
		id, err := s.EnsureLane(ctx, Lane{
			Slug: "pledge-2", ChainID: "shared-chain", Incarnation: incarnation,
			AnchorHeight: 10, AnchorHash: hash(anchor),
		})
		if err != nil || id != int64(incarnation) {
			t.Fatalf("existing incarnation %d changed: id=%d err=%v", incarnation, id, err)
		}
	}
	assertCoverage(t, s, ctx, 1, []Range{{10, 10}})
	if next, err := s.LiveNext(ctx, 1, 50); err != nil || next != 11 {
		t.Fatalf("existing live cursor changed: next=%d err=%v", next, err)
	}
	var messageType string
	err := s.pool.QueryRow(ctx, `SELECT type_url FROM messages WHERE incarnation_id=1 AND height=10`).Scan(&messageType)
	if err != nil || messageType != "/fixture.Message" {
		t.Fatalf("existing message changed: type=%s err=%v", messageType, err)
	}
	if _, err := s.pool.Exec(ctx, `DELETE FROM transactions WHERE incarnation_id=1 AND height=10`); err == nil {
		t.Fatal("migration lost an existing month-local foreign key")
	}
}

func TestMigrationRefusesMultipleLanes(t *testing.T) {
	s, ctx := integrationStore(t)
	seedLegacyArchive(t, s, ctx)
	if _, err := s.pool.Exec(ctx, `INSERT INTO lanes (slug, incarnation, chain_id, anchor_height, anchor_hash)
		VALUES ('pledge-3', 1, 'shared-chain', 10, decode(repeat('e',64),'hex'))`); err != nil {
		t.Fatal(err)
	}
	if err := s.Migrate(ctx); err == nil || !strings.Contains(err.Error(), "archive contains multiple lanes") {
		t.Fatalf("expected split requirement, got %v", err)
	}
	var count, version int
	if err := s.pool.QueryRow(ctx, `SELECT count(*), (SELECT max(version) FROM archive_schema_migrations) FROM lanes`).Scan(&count, &version); err != nil || count != 3 || version != 1 {
		t.Fatalf("failed migration changed legacy archive: count=%d version=%d err=%v", count, version, err)
	}
}

// A version 2 worker could create the journal independently of migrations.
func TestMigrateReaderJournal(t *testing.T) {
	s, ctx := integrationStore(t)
	seedLegacyArchive(t, s, ctx)
	if _, err := s.pool.Exec(ctx, laneArchiveSchema); err != nil {
		t.Fatal(err)
	}
	if _, err := s.pool.Exec(ctx, `
 INSERT INTO archive_schema_migrations VALUES (2);
 CREATE TABLE readnode_changes(
 incarnation_id bigint REFERENCES incarnations(id),height bigint NOT NULL,block_hash bytea NOT NULL,
 profile text NOT NULL,changes jsonb NOT NULL,PRIMARY KEY(incarnation_id,height,profile));
 UPDATE blocks SET block_results='{"app_hash":"BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB","txs_results":[{"code":0,"events":[{"type":"wasm","attributes":[{"key":"_contract_address","value":"hub"}]}]}]}';
 INSERT INTO readnode_changes SELECT incarnation_id,height,block_hash,'bank','[{"store":"bank","key":"AQ==","value":"Ag==","extra":3}]' FROM blocks;`); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := s.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := s.IndexHistory(ctx, 1, 10); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	var contract string
	if err := s.pool.QueryRow(ctx, "SELECT contract FROM contract_events WHERE height=10").Scan(&contract); err != nil || contract != "hub" {
		t.Fatal(contract, err)
	}
	capture := func(data string) error {
		return s.WriteCapture(ctx, 1, 10, bytes.Repeat([]byte{0xaa}, 32), bytes.Repeat([]byte{0xbb}, 32), "bank", []byte(data))
	}
	if err := capture(`[{"store":"bank","key":"AQ==","value":"Ag==","extra":3}]`); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"null", "[null]", `[{"store":"bank","key":"!"}]`, `[{"store":"bank","key":"AQ==","value":"Ag==","extra":4}]`} {
		if err := capture(bad); err == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
}
