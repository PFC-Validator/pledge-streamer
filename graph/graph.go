// Package graph projects an archive into Apache AGE in the same PostgreSQL DB.
package graph

import (
	"context"
	"errors"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Project the difference of two interval sets. A simple height cursor would
// skip every historical fill arriving below the first live block.
const schema = `CREATE TABLE IF NOT EXISTS readnode_graph(
 incarnation_id bigint PRIMARY KEY REFERENCES incarnations(id),
 delivered int8multirange NOT NULL DEFAULT '{}')`
const work = `WITH pending AS (
 SELECT range_agg(int8range(start_height,end_height,'[]')) -
 (SELECT delivered FROM readnode_graph WHERE incarnation_id=$1) AS gaps
 FROM coverage_ranges WHERE incarnation_id=$1)
 SELECT lower(r),least(lower(r)+31,upper(r)-1)
 FROM pending CROSS JOIN LATERAL unnest(gaps) r ORDER BY lower(r) LIMIT 1`

// Keep raw chain strings in bound agtype parameters. MERGE by stable identity
// allows a deliberate projection rebuild without duplicating relationships.
const moves = `SELECT CASE WHEN count(*)>0 THEN jsonb_build_object('rows',jsonb_agg(jsonb_build_object(
 'src',t.sender,'dst',t.recipient,'amount',t.amount::text,'denom',t.denom,
 'height',b.height,'tx',t.tx_index,'event',t.event_index,'ordinal',t.transfer_index,
 'id',concat_ws('/',b.incarnation_id,encode(b.block_hash,'hex'),t.tx_index,t.event_index,t.transfer_index),
 'inc',i.incarnation,'lane',l.slug,'scope',b.incarnation_id)))::text END
 FROM blocks b JOIN transfers t USING (incarnation_id,block_month,height)
 JOIN transactions x USING (incarnation_id,block_month,height,tx_index)
 JOIN incarnations i ON i.id=b.incarnation_id CROSS JOIN lane_details l
 WHERE b.incarnation_id=$1 AND b.height BETWEEN $2 AND $3 AND x.result_code=0`

const accounts = `SELECT * FROM cypher('pledge',$$
 UNWIND $rows AS r
 MERGE (s:Account {id:toString(r.scope)+'/'+r.src})
 SET s.address=r.src,s.lane=r.lane,s.incarnation=r.inc
 MERGE (d:Account {id:toString(r.scope)+'/'+r.dst})
 SET d.address=r.dst,d.lane=r.lane,d.incarnation=r.inc
 MERGE (s)-[e:TRANSFERRED {id:r.id}]->(d)
 SET e.amount=r.amount,e.denom=r.denom,e.height=r.height,e.tx=r.tx,e.event=r.event,e.ordinal=r.ordinal
 RETURN count(e)
 $$,$1) AS (n agtype)`

const calls = `SELECT CASE WHEN count(*)>0 THEN jsonb_build_object('rows',jsonb_agg(jsonb_build_object(
 'address',m.contract_address,'msg',m.message_index,'kind',m.type_url,
 'height',b.height,'tx',m.tx_index,'hash',encode(x.tx_hash,'hex'),'code',x.result_code,
 'id',concat_ws('/',b.incarnation_id,encode(b.block_hash,'hex'),m.tx_index),
 'inc',i.incarnation,'lane',l.slug,'scope',b.incarnation_id)))::text END
 FROM blocks b JOIN messages m USING (incarnation_id,block_month,height)
 JOIN transactions x USING (incarnation_id,block_month,height,tx_index)
 JOIN incarnations i ON i.id=b.incarnation_id CROSS JOIN lane_details l
 WHERE b.incarnation_id=$1 AND b.height BETWEEN $2 AND $3 AND m.contract_address IS NOT NULL`

const contracts = `SELECT * FROM cypher('pledge',$$
 UNWIND $rows AS r
 MERGE (t:Tx {id:r.id})
 SET t.hash=r.hash,t.height=r.height,t.position=r.tx,t.code=r.code,t.lane=r.lane,t.incarnation=r.inc
 MERGE (d:Account {id:toString(r.scope)+'/'+r.address})
 SET d.address=r.address,d.lane=r.lane,d.incarnation=r.inc,d.contract=true
 MERGE (t)-[e:ADDRESSES {position:r.msg}]->(d)
 SET e.kind=r.kind
 RETURN count(e)
 $$,$1) AS (n agtype)`

func step(ctx context.Context, db *pgxpool.Pool, id int64) error {
	return pgx.BeginTxFunc(ctx, db, pgx.TxOptions{IsoLevel: pgx.RepeatableRead}, func(tx pgx.Tx) error {
		var first, last int64
		if _, err := tx.Exec(ctx, `INSERT INTO readnode_graph(incarnation_id) VALUES ($1) ON CONFLICT DO NOTHING`, id); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `SELECT 1 FROM readnode_graph WHERE incarnation_id=$1 FOR UPDATE`, id); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, work, id).Scan(&first, &last); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `SET LOCAL search_path=ag_catalog,public`); err != nil {
			return err
		}
		for _, q := range [][2]string{{moves, accounts}, {calls, contracts}} {
			var payload *string
			if err := tx.QueryRow(ctx, q[0], id, first, last).Scan(&payload); err != nil {
				return err
			}
			if payload != nil {
				if _, err := tx.Exec(ctx, q[1], *payload); err != nil {
					return err
				}
			}
		}
		_, err := tx.Exec(ctx, `UPDATE readnode_graph SET delivered=delivered+int8multirange(int8range($2,$3,'[]')) WHERE incarnation_id=$1`, id, first, last)
		return err
	})
}

func Run(ctx context.Context, db *pgxpool.Pool, id int64) error {
	ready := false
	for ctx.Err() == nil {
		attempt, cancel := context.WithTimeout(ctx, 30*time.Second)
		var err error
		if !ready {
			_, err = db.Exec(attempt, schema)
			ready = err == nil
		}
		if ready {
			err = step(attempt, db, id)
		}
		cancel()
		if err == nil {
			continue
		}
		retry := time.Second
		if !errors.Is(err, pgx.ErrNoRows) {
			log.Printf("AGE projection paused: %v", err)
			retry = 5 * time.Second
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(retry):
		}
	}
	return nil
}
