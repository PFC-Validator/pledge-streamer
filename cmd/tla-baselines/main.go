// Command tla-baselines repairs one closed Phoenix report per invocation.
// A short archive fill phase and an unprivileged collection phase share only
// the report height and the heights of missing reference blocks.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/PFC-Validator/pledge-streamer/archive"
	"github.com/PFC-Validator/pledge-streamer/internal/tla"
	"github.com/PFC-Validator/pledge-streamer/internal/tla/checkpoint"
	"github.com/jackc/pgx/v5"
)

type plan struct {
	ID, Report int64
	Heights    []int64
}

func main() {
	lcd := flag.String("lcd", "", "historical Phoenix LCD")
	rpc := flag.String("rpc", "", "historical Phoenix RPC for prepare only")
	path := flag.String("plan", "", "per-run plan file")
	prepare := flag.Bool("prepare", false, "select newest incomplete report and fill reference blocks")
	flag.Parse()
	dsn := os.Getenv("DATABASE_URL")
	if *lcd == "" || *path == "" || dsn == "" || *prepare != (*rpc != "") {
		flag.Usage()
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	var err error
	if *prepare {
		err = preparePlan(ctx, dsn, *rpc, *lcd, *path)
	} else {
		err = apply(ctx, dsn, *lcd, *path)
	}
	if err != nil {
		log.Fatal(err)
	}
}

func preparePlan(ctx context.Context, dsn, rpc, lcd, path string) error {
	db, err := archive.Attach(ctx, dsn, "phoenix-1", "phoenix-1", 1)
	if err != nil {
		return errors.New("cannot attach Phoenix archive")
	}
	defer db.Close()
	p := plan{ID: db.ID()}
	var end time.Time
	err = db.Pool().QueryRow(ctx, `SELECT r.height,c.block_time
 FROM tla_shadow.reports r JOIN tla_shadow.checkpoints c USING (incarnation,height)
 WHERE r.incarnation=$1 AND r.version=$2
 AND (r.report->'Gaps') ?| array['30d baseline unavailable','90d baseline unavailable']
 ORDER BY r.height DESC LIMIT 1`, p.ID, tla.ReportVersion).Scan(&p.Report, &end)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if p.Report > 0 {
		for _, days := range []int{30, 90} {
			target := end.UTC().AddDate(0, 0, -days)
			var present bool
			err = db.Pool().QueryRow(ctx, `SELECT EXISTS(
 SELECT FROM tla_shadow.checkpoints WHERE incarnation=$1 AND block_time BETWEEN $2 AND $3
 UNION ALL SELECT FROM tla_shadow.baselines WHERE incarnation=$1 AND block_time BETWEEN $2 AND $3)`, p.ID, target.Add(-2*time.Hour), target).Scan(&present)
			if err != nil {
				return err
			}
			if present {
				continue
			}
			h, err := checkpoint.ReferenceHeight(ctx, lcd, p.Report, end, target)
			if err != nil {
				return err
			}
			gaps, err := db.Fill(ctx, h, h, []archive.EndpointConfig{{URL: rpc, RequestsPerSecond: 1, MaxInFlight: 1}}, false)
			if err != nil {
				return fmt.Errorf("fill %d: %w", h, err)
			}
			if len(gaps) > 0 {
				return fmt.Errorf("missing block %d after fill", h)
			}
			p.Heights = append(p.Heights, h)
			log.Printf("report=%d days=%d verified block=%d", p.Report, days, h)
		}
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return err
	}
	return os.WriteFile(path, raw, 0600)
}

func apply(ctx context.Context, dsn, lcd, path string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var p plan
	if err = json.Unmarshal(raw, &p); err != nil {
		return err
	}
	if p.ID < 1 || len(p.Heights) > 2 {
		return errors.New("invalid baseline plan")
	}
	if p.Report == 0 {
		log.Print("no outstanding reports")
		return nil
	}
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return errors.New("cannot connect to Phoenix projection")
	}
	defer conn.Close(ctx)
	for _, h := range p.Heights {
		if h <= 0 || h >= p.Report {
			return errors.New("invalid reference height")
		}
		s, err := checkpoint.Collect(ctx, lcd, h, 3)
		if err != nil {
			return fmt.Errorf("collect %d: %w", h, err)
		}
		if len(s.Gaps) > 0 {
			return fmt.Errorf("incomplete reference %d: %v", h, s.Gaps)
		}
		if err = checkpoint.Baseline(ctx, conn, p.ID, s); err != nil {
			return err
		}
		log.Printf("imported height=%d time=%s", h, s.Time.UTC())
	}
	if err = checkpoint.Rebuild(ctx, conn, p.ID, p.Report); err != nil {
		return err
	}
	log.Printf("rebuilt report=%d", p.Report)
	return nil
}
