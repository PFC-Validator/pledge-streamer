package main

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
)

type progress struct {
	id, next, first, last, ranges int64
}

// Coverage can include backfills past the live cursor. Report each separately.
// Check the immutable lane and read-only session on every readiness check.
func inspect(ctx context.Context, db *pgxpool.Pool, lane store.Lane) (progress, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var p progress
	err := db.QueryRow(ctx, `SELECT i.id,c.next_height,COALESCE(min(r.start_height),0),COALESCE(max(r.end_height),0),count(r.start_height)
 FROM incarnations i JOIN live_cursors c ON c.incarnation_id=i.id
 CROSS JOIN lane_details l LEFT JOIN coverage_ranges r ON r.incarnation_id=i.id
 WHERE l.singleton AND l.slug=$1 AND i.chain_id=$2 AND i.incarnation=$3
 AND i.anchor_height=$4 AND i.anchor_hash=decode($5,'hex')
 AND current_setting('transaction_read_only')='on'
 AND NOT EXISTS (SELECT FROM unnest(ARRAY['blocks','transactions','messages','account_activity','transfers','coverage_ranges','archive_retention']) AS x(tbl)
 WHERE NOT has_table_privilege(current_user,x.tbl,'SELECT'))
 GROUP BY i.id,c.next_height`, lane.Slug, lane.ChainID, lane.Incarnation, lane.AnchorHeight, lane.AnchorHash).Scan(&p.id, &p.next, &p.first, &p.last, &p.ranges)
	return p, err
}

func registerHealth(mux *http.ServeMux, db *pgxpool.Pool, lane store.Lane, id int64) {
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintln(w, `{"status":"ok"}`)
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		p, err := inspect(r.Context(), db, lane)
		if err != nil || p.id != id {
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprintln(w, `{"status":"unavailable"}`)
			return
		}
		fmt.Fprintln(w, `{"status":"ready"}`)
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		gauge := func(name string, value int64) {
			fmt.Fprintf(w, "# TYPE archive_api_%s gauge\narchive_api_%s{lane=%q,incarnation=\"%d\"} %d\n", name, name, lane.Slug, lane.Incarnation, value)
		}
		p, err := inspect(r.Context(), db, lane)
		if err != nil || p.id != id {
			gauge("ready", 0)
			return
		}
		gauge("ready", 1)
		gauge("live_next_height", p.next)
		gauge("first_height", p.first)
		gauge("last_height", p.last)
		gauge("coverage_ranges", p.ranges)
		gauge("connections_acquired", int64(db.Stat().AcquiredConns()))
	})
}
