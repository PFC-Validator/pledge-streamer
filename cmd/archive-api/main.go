// Command archive-api serves one existing archive through read-only pools.
// It opens an existing lane and runs independently of the consensus peer.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/PFC-Validator/pledge-streamer/archive"
	"github.com/PFC-Validator/pledge-streamer/gqlapi"
	"github.com/PFC-Validator/pledge-streamer/internal/archiveidentity"
	"github.com/PFC-Validator/pledge-streamer/internal/privatehttp"
	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"github.com/PFC-Validator/pledge-streamer/replica"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"
)

func main() {
	if len(os.Args) < 2 || os.Args[1] != "serve" {
		log.Fatal("usage: archive-api serve [flags]")
	}
	flags := flag.NewFlagSet("serve", flag.ExitOnError)
	listen := flags.String("listen", "127.0.0.1:8080", "explorer REST listen address")
	private := flags.String("private-listen", "127.0.0.1:8787", "trusted private REST, GraphQL and replay listener (includes raw state)")
	pin := archiveidentity.Bind(flags)
	flags.Parse(os.Args[2:])
	if flags.NArg() != 0 || os.Getenv("DATABASE_URL") == "" || *listen == "" || *private == "" || *listen == *private {
		log.Fatal("expected DATABASE_URL, separate listener addresses and no extra arguments")
	}
	lane, err := archiveidentity.Resolve(*pin)
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, *listen, *private, os.Getenv("DATABASE_URL"), lane); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, addr, internal, dsn string, lane store.Lane) error {
	// Separate pools preserve explorer availability during expensive reports.
	rest, err := archive.OpenReader(ctx, dsn)
	if err != nil {
		return err
	}
	defer rest.Close()
	db, err := archive.OpenReader(ctx, dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	g, runCtx := errgroup.WithContext(ctx)
	private, err := readerAPI(runCtx, db, lane)
	if err != nil {
		return err
	}
	srv := &http.Server{Addr: internal, Handler: privatehttp.Guard(internal, private), ReadHeaderTimeout: 4 * time.Second, WriteTimeout: 20 * time.Second, IdleTimeout: 30 * time.Second}
	g.Go(func() error { return archive.Serve(runCtx, addr, rest) })
	g.Go(func() error {
		stop := context.AfterFunc(runCtx, func() { _ = srv.Close() })
		defer stop()
		err := srv.ListenAndServe()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	})
	return g.Wait()
}

func readerAPI(ctx context.Context, db *pgxpool.Pool, lane store.Lane) (http.Handler, error) {
	status, err := inspect(ctx, db, lane)
	if err != nil {
		return nil, errors.New("expected a readable archive matching the pinned lane, incarnation, chain ID, anchor and live cursor")
	}
	var snapshot string
	var shadow bool
	if lane.ChainID == "phoenix-1" && lane.Slug == "phoenix-1" {
		snapshot = os.Getenv("PLEDGE_TLA_SNAPSHOT")
		shadow = os.Getenv("PLEDGE_TLA_SHADOW") == "1"
	}
	schema, err := gqlapi.HistoricalWithOptions(ctx, db, status.id, gqlapi.Options{ViewPlan: os.Getenv("PLEDGE_STATE_VIEWS"), TLASnapshot: snapshot, TLAShadow: shadow, TokenSnapshot: os.Getenv("PLEDGE_TOKEN_SNAPSHOT")})
	if err != nil {
		return nil, err
	}
	check := schema.Exec(ctx, "{archive{chainId lastHeight} block{height}}", "", nil)
	if len(check.Errors) > 0 {
		return nil, fmt.Errorf("archive startup read failed (%d errors)", len(check.Errors))
	}
	mux := http.NewServeMux()
	mux.Handle("POST /graphql", gqlapi.Transport(ctx, schema))
	mux.Handle("GET /{$}", gqlapi.HistoricalDirectory(lane.Slug, lane.Incarnation))
	mux.Handle("/v1/", archive.Handler(db))
	mux.HandleFunc("GET /summaries", summaries(db, lane, status.id))
	mux.Handle("/", replica.Handler(db, status.id))
	registerHealth(mux, db, lane, status.id)
	return mux, nil
}
