package graph

import (
	"errors"
	"fmt"
	"os"
	"testing"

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
}
