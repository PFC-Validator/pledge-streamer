// Command project-api serves one operator-approved, versioned event projection.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/PFC-Validator/pledge-streamer/archive"
	"github.com/PFC-Validator/pledge-streamer/gqlapi"
	"github.com/PFC-Validator/pledge-streamer/internal/archiveidentity"
	"github.com/PFC-Validator/pledge-streamer/internal/privatehttp"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"
)

func main() {
	if err := run(); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func run() error {
	pin := archiveidentity.Bind(flag.CommandLine)
	file := flag.String("manifest", "", "approved project YAML")
	owner := flag.String("owner", "", "operator-assigned team")
	preview := flag.Bool("check", false, "validate and print schema without database access")
	addr := flag.String("listen", "127.0.0.1:8789", "private loopback address")
	flag.Parse()
	if flag.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	lane, err := archiveidentity.Resolve(*pin)
	if err != nil {
		return err
	}
	project, err := gqlapi.LoadProject(*file, *owner, lane)
	if err != nil {
		return err
	}
	schema, sdl, err := project.Compile()
	if err != nil {
		return err
	}
	if *preview {
		fmt.Println("# POST", project.Path())
		fmt.Print(sdl)
		return nil
	}
	host, _, err := net.SplitHostPort(*addr)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		return errors.New("use a numeric loopback address")
	}
	input, output := os.Getenv("DATABASE_URL"), os.Getenv("PROJECT_DATABASE_URL")
	if input == "" || output == "" || input == output {
		return errors.New("set distinct DATABASE_URL and PROJECT_DATABASE_URL")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	source, err := archive.OpenReader(ctx, input)
	if err != nil {
		return err
	}
	defer source.Close()
	cfg, err := pgxpool.ParseConfig(output)
	if err != nil {
		return errors.New("invalid project database configuration")
	}
	cfg.MaxConns = 6
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = "5000"
	cfg.ConnConfig.RuntimeParams["lock_timeout"] = "1500"
	index, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return errors.New("cannot configure project database")
	}
	defer index.Close()
	if err := project.Open(ctx, source, index); err != nil {
		return err
	}
	group, run := errgroup.WithContext(ctx)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		w.Header().Set("Cache-Control", "no-store")
		if !project.Ready(ctx) {
			http.Error(w, "project catching up", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.Handle("POST "+project.Path(), gqlapi.Transport(run, schema))
	srv := &http.Server{Addr: *addr, Handler: privatehttp.Guard(*addr, mux), ReadHeaderTimeout: 4 * time.Second, WriteTimeout: 20 * time.Second, IdleTimeout: 30 * time.Second}
	group.Go(func() error {
		cancel := context.AfterFunc(run, func() { _ = srv.Close() })
		defer cancel()
		log.Printf("serving %s on %s", project.Path(), *addr)
		err := srv.ListenAndServe()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	})
	group.Go(func() error {
		for run.Err() == nil {
			batch, cancel := context.WithTimeout(run, 20*time.Second)
			more, err := project.Step(batch)
			cancel()
			if err != nil {
				return err
			}
			if !more {
				select {
				case <-run.Done():
					return nil
				case <-time.After(time.Second):
				}
			}
		}
		return nil
	})
	return group.Wait()
}
