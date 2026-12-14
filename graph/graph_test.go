package graph

import (
	"errors"
	"fmt"
	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"os"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/archive"
	"github.com/jackc/pgx/v5"
)

// Provide an empty disposable DB with graph/setup.sql applied.
func TestAGE(t *testing.T) {
	dsn := os.Getenv("PLEDGE_TEST_AGE_URL")
	if dsn == "" {
		t.Skip("set PLEDGE_TEST_AGE_URL to a disposable AGE database")
	}
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= 2; i++ {
		a, err := archive.Open(ctx, dsn, archive.Lane{Slug: "graph-test", Incarnation: i, ChainID: "demo", AnchorHeight: 1, AnchorHash: fmt.Sprintf("%064X", 1)})
		check(err)
		defer a.Close()
		db := a.Pool()
		_, err = db.Exec(ctx, schema)
		check(err)
		for _, h := range []int{3, 1, 2} {
			b := fmt.Sprintf(`{"block_id":{"hash":"%064X"},"block":{"header":{"chain_id":"demo","height":"%d","time":"2025-02-01T00:00:00Z","last_block_id":{"hash":"%064X"}},"data":{"txs":["AQ=="]},"last_commit":null}}`, h, h, h-1)
			r := fmt.Sprintf(`{"height":"%d","txs_results":[{"code":0,"gas_wanted":"56","gas_used":"53","events":[]}]}`, h)
			check(a.Write(ctx, int64(h), []byte(b), []byte(r), false))
			_, err = db.Exec(ctx, `INSERT INTO transfers SELECT incarnation_id,block_month,height,0,0,'sender','recipient','utest',123456789012345678901234567890,1 FROM blocks WHERE incarnation_id=$1 AND height=$2`, a.ID(), h)
			check(err)
			_, err = db.Exec(ctx, `INSERT INTO messages(incarnation_id,block_month,height,tx_index,message_index,type_url,contract_address)
 SELECT incarnation_id,block_month,height,0,0,'/test','contract' FROM blocks WHERE incarnation_id=$1 AND height=$2`, a.ID(), h)
			check(err)
			check(step(ctx, db, a.ID()))
		}
		if err = step(ctx, db, a.ID()); !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("unexpected work: %v", err)
		}
		_, err = db.Exec(ctx, `UPDATE readnode_graph SET delivered='{}' WHERE incarnation_id=$1`, a.ID())
		check(err)
		check(step(ctx, db, a.ID()))
		check(pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "SET LOCAL search_path=ag_catalog,public"); err != nil {
				return err
			}
			for _, q := range []string{
				`SELECT n::text FROM cypher('pledge',$$ MATCH ()-[e:TRANSFERRED]->() WHERE e.amount='123456789012345678901234567890' RETURN count(e) $$) AS (n agtype)`,
				`SELECT n::text FROM cypher('pledge',$$ MATCH ()-[e:ADDRESSES]->() RETURN count(e) $$) AS (n agtype)`,
			} {
				var n string
				if err := tx.QueryRow(ctx, q).Scan(&n); err != nil {
					return err
				}
				if n != fmt.Sprint(i*3) {
					return fmt.Errorf("count after replay %s, want %d", n, i*3)
				}
			}
			return nil
		}))
	}

	// A fourth height in a different month spans both row and byte pages.
	// Shared vertices must survive the expiration of the previous month.
	db, err := store.Open(ctx, dsn)
	check(err)
	defer db.Close()
	pool := db.Pool()
	var id int64
	check(pool.QueryRow(ctx, "SELECT id FROM incarnations WHERE incarnation=1").Scan(&id))
	check(db.WriteBlocks(ctx, id, []store.Block{{
		Height: 4, Hash: fmt.Sprintf("%064x", 4), ParentHash: fmt.Sprintf("%064x", 3),
		Header: []byte(`{"chain_id":"demo"}`), Results: []byte(`{"txs_results":[{"code":0}]}`),
		Time:         time.Date(2025, 3, 1, 0, 0, 0, 0, time.UTC),
		Transactions: []store.Transaction{{Raw: []byte{1}}},
	}}))
	_, err = pool.Exec(ctx, `INSERT INTO transfers SELECT incarnation_id,block_month,height,0,n,'sender','recipient','coin',1,1
 FROM blocks CROSS JOIN generate_series(1,$2::int) n WHERE incarnation_id=$1 AND height=4`, id, maxRows+1)
	check(err)
	_, err = pool.Exec(ctx, `INSERT INTO messages (incarnation_id,block_month,height,tx_index,message_index,type_url,contract_address)
 SELECT incarnation_id,block_month,height,0,n,repeat('k',60000),'contract'
 FROM blocks CROSS JOIN generate_series(1,10) n WHERE incarnation_id=$1 AND height=4`, id)
	check(err)
	for phase := 0; phase < 3; phase++ {
		check(step(ctx, pool, id))
		var delivered bool
		var resume *progress
		check(pool.QueryRow(ctx, "SELECT delivered @> 4::bigint,resume FROM readnode_graph WHERE incarnation_id=$1", id).Scan(&delivered, &resume))
		if phase < 2 && (delivered || resume == nil || resume.Calls != (phase == 1) || resume.Height != 4) {
			t.Fatalf("phase %d advanced prematurely or lost progress: %+v", phase, resume)
		}
		if phase == 2 && (!delivered || resume != nil) {
			t.Fatalf("incomplete height after resume: %+v", resume)
		}
	}
	counts := func(transfers, addresses, accounts, transactions int) {
		t.Helper()
		for label, want := range map[string]int{"TRANSFERRED": transfers, "ADDRESSES": addresses, "Account": accounts, "Tx": transactions} {
			var got int
			check(pool.QueryRow(ctx, "SELECT count(*) FROM "+pgx.Identifier{"pledge", label}.Sanitize()).Scan(&got))
			if got != want {
				t.Fatalf("%s count %d want %d", label, got, want)
			}
		}
	}
	counts(maxRows+7, 16, 6, 7)
	check(db.Maintain(ctx, time.Date(2025, 4, 1, 0, 0, 0, 0, time.UTC), 1))
	counts(maxRows+1, 10, 3, 1)
	var retained string
	check(pool.QueryRow(ctx, "SELECT delivered::text FROM readnode_graph WHERE incarnation_id=$1", id).Scan(&retained))
	if retained != "{[4,5)}" {
		t.Fatalf("unexpected retained coverage %s", retained)
	}
	_, err = pool.Exec(ctx, "UPDATE readnode_graph SET delivered='{}' WHERE incarnation_id=$1", id)
	check(err)
	check(step(ctx, pool, id))
	check(db.Maintain(ctx, time.Date(2025, 5, 1, 0, 0, 0, 0, time.UTC), 1))
	counts(0, 0, 0, 0)
	if err := step(ctx, pool, id); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("resumed an expired height: %v", err)
	}
}
