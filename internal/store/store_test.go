package store

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestMergeCoverage(t *testing.T) {
	input := []Range{{61, 63}, {10, 20}, {58, 60}, {30, 33}, {20, 29}, {11, 11}}
	want := []Range{{10, 33}, {58, 63}}
	if got := mergeRanges(input); !reflect.DeepEqual(got, want) {
		t.Fatalf("coverage = %v, want %v", got, want)
	}
}

func TestEventProjection(t *testing.T) {
	events := []event{
		{Type: "transfer", Attributes: []attribute{
			{"c2VuZGVy", "c2VuZGVyMQ=="}, {"cmVjaXBpZW50", "cmVjZWl2ZXIx"}, {"amount", "100uluna,9223372036854775808ibc/hash"},
		}},
		{Type: "coin_received", Attributes: []attribute{{"receiver", "receiver1"}, {"amount", "100uluna"}}},
		{Type: "wasm-claim", Attributes: []attribute{{"_contract_address", "contract1"}}},
	}
	activity, transfers := project(Transaction{Messages: []Message{{Sender: "sender1", ContractAddress: "contract1"}}}, events)
	want := []transfer{{"sender1", "receiver1", "uluna", "100", 0}, {"sender1", "receiver1", "ibc/hash", "9223372036854775808", 0}}
	if !reflect.DeepEqual(transfers, want) || !reflect.DeepEqual(activity["receiver1"], []string{"recipient"}) ||
		!reflect.DeepEqual(activity["contract1"], []string{"contract"}) {
		t.Fatalf("activity = %v, transfers = %v", activity, transfers)
	}
	if _, failed := project(Transaction{Code: 5}, events); len(failed) != 0 {
		t.Fatalf("failed transaction projected %v", failed)
	}
}

func integrationStore(t *testing.T) (*Store, context.Context) {
	t.Helper()
	dsn := os.Getenv("PLEDGE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set PLEDGE_TEST_DATABASE_URL to test with PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)

	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	namespace := "pledge_store_test_" + hex.EncodeToString(suffix[:])
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{namespace}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := admin.Exec(cleanup, "DROP SCHEMA "+pgx.Identifier{namespace}.Sanitize()+" CASCADE"); err != nil {
			t.Error(err)
		}
	})

	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	config.ConnConfig.RuntimeParams["search_path"] = namespace
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	s := &Store{pool: pool}
	t.Cleanup(s.Close)
	return s, ctx
}

func TestStoreIntegration(t *testing.T) {
	s, ctx := integrationStore(t)
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Migrate(ctx); err != nil {
		t.Fatalf("rerun migrate: %v", err)
	}

	lane, err := s.EnsureLane(ctx, Lane{Slug: "pledge-2", ChainID: "shared-chain", Incarnation: 1, AnchorHeight: 10, AnchorHash: hash("a")})
	if err != nil {
		t.Fatal(err)
	}
	other, err := s.EnsureLane(ctx, Lane{Slug: "pledge-2", ChainID: "shared-chain", Incarnation: 2, AnchorHeight: 10, AnchorHash: hash("d")})
	if err != nil || lane == other {
		t.Fatalf("other fork: lane=%d, err=%v", other, err)
	}
	if _, err := s.EnsureLane(ctx, Lane{Slug: "pledge-2", ChainID: "shared-chain", Incarnation: 1, AnchorHeight: 10, AnchorHash: hash("d")}); !errors.Is(err, ErrConflict) {
		t.Fatalf("conflicting anchor: %v", err)
	}

	if _, err := s.EnsureLane(ctx, Lane{Slug: "pledge-3", ChainID: "shared-chain", Incarnation: 1, AnchorHeight: 10, AnchorHash: hash("a")}); !errors.Is(err, ErrConflict) {
		t.Fatalf("other lane must be rejected: %v", err)
	}

	older := fixtureBlock(10, time.Date(2023, 12, 31, 23, 59, 59, 0, time.UTC), "a", "9")
	older.Transactions = []Transaction{{Raw: []byte{1, 2, 3}, Messages: []Message{{TypeURL: "/example.Msg", Sender: "sender1", Body: json.RawMessage(`{"@type":"/example.Msg"}`)}}}}
	older.Results = json.RawMessage(`{"txs_results":[{"code":0,"events":[{"type":"transfer","attributes":[{"key":"sender","value":"sender1"},{"key":"recipient","value":"recipient1"},{"key":"amount","value":"9223372036854775808ibc/token"}]}]}]}`)
	first := fixtureBlock(11, older.Time.Add(time.Second), "b", "a")
	second := fixtureBlock(12, first.Time.Add(time.Second), "c", "b")
	if err := s.WriteBlocks(ctx, lane, []Block{second, older}); err != nil {
		t.Fatal(err)
	}
	assertCoverage(t, s, ctx, lane, []Range{{10, 10}, {12, 12}})
	if err := s.WriteBlocks(ctx, lane, []Block{first, older}); err != nil {
		t.Fatal(err)
	}
	assertCoverage(t, s, ctx, lane, []Range{{10, 12}})

	var amount string
	if err := s.pool.QueryRow(ctx, `SELECT amount::text FROM transfers WHERE incarnation_id = $1`, lane).Scan(&amount); err != nil || amount != "9223372036854775808" {
		t.Fatalf("stored amount=%q, err=%v", amount, err)
	}
	var events string
	if err := s.pool.QueryRow(ctx, `SELECT block_results->'finalize_block_events'->0->>'type'
		FROM blocks WHERE incarnation_id = $1 AND height = 11`, lane).Scan(&events); err != nil || events != "mint" {
		t.Fatalf("empty block events=%q, err=%v", events, err)
	}

	badNeighbor := fixtureBlock(13, second.Time.Add(time.Second), "d", "9")
	if err := s.WriteBlocks(ctx, lane, []Block{badNeighbor}); !errors.Is(err, ErrConflict) {
		t.Fatalf("discontinuous parent: %v", err)
	}
	if err := s.WriteBlocks(ctx, other, []Block{older}); !errors.Is(err, ErrConflict) {
		t.Fatalf("wrong lane anchor: %v", err)
	}
	assertCoverage(t, s, ctx, lane, []Range{{10, 12}})

	if next, err := s.LiveNext(ctx, lane, 11); err != nil || next != 11 {
		t.Fatalf("initial cursor=%d, err=%v", next, err)
	}
	if err := s.AdvanceLive(ctx, lane, 13); err != nil {
		t.Fatal(err)
	}
	if err := s.AdvanceLive(ctx, lane, 12); err != nil {
		t.Fatal(err)
	}
	if next, err := s.LiveNext(ctx, lane, 14); err != nil || next != 13 {
		t.Fatalf("persisted cursor=%d, err=%v", next, err)
	}

	maintain := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	if err := s.Maintain(ctx, maintain, 24); err != nil {
		t.Fatalf("expire dependent partitions: %v", err)
	}
	assertCoverage(t, s, ctx, lane, []Range{{11, 12}})
	// The retained January partition still rejects a transfer whose transaction is absent.
	_, err = s.pool.Exec(ctx, `INSERT INTO transfers (incarnation_id, block_month, height, tx_index, transfer_index,
		sender, recipient, denom, amount, event_index) VALUES ($1,'2024-01-01',11,5,0,'s','r','uluna',1,0)`, lane)
	if err == nil {
		t.Fatal("retained partition lost its transaction foreign key")
	}
	if err := s.Maintain(ctx, maintain, 24); err != nil {
		t.Fatalf("rerun maintain: %v", err)
	}
	if err := s.WriteBlocks(ctx, lane, []Block{older}); !errors.Is(err, ErrExpired) {
		t.Fatalf("expired write: %v", err)
	}

	nextBlock := fixtureBlock(13, second.Time.Add(time.Second), "e", "c")
	nextBlock.Transactions, nextBlock.Results = older.Transactions, older.Results
	if err := s.WriteBlocks(ctx, lane, []Block{nextBlock}); err != nil {
		t.Fatal(err)
	}
	otherBlock := fixtureBlock(10, first.Time, "d", "9")
	if err := s.WriteBlocks(ctx, other, []Block{otherBlock}); err != nil {
		t.Fatal(err)
	}

	assertCoverage(t, s, ctx, other, []Range{{10, 10}})
	assertCoverage(t, s, ctx, lane, []Range{{11, 13}})
}

func fixtureBlock(height int64, moment time.Time, blockHash, parent string) Block {
	return Block{Height: height, Time: moment, Hash: hash(blockHash), ParentHash: hash(parent),
		Header:  json.RawMessage(`{"chain_id":"shared-chain"}`),
		Results: json.RawMessage(`{"txs_results":null,"finalize_block_events":[{"type":"mint"}]}`)}
}

func hash(digit string) string { return strings.Repeat(digit, 64) }

func assertCoverage(t *testing.T, s *Store, ctx context.Context, lane int64, want []Range) {
	t.Helper()
	got, err := s.Coverage(ctx, lane)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("coverage = %v, err=%v, want %v", got, err, want)
	}
}
