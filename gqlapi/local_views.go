package gqlapi

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/PFC-Validator/pledge-streamer/appviews"
)

// StartLocalViews serves the shared read-only query cache on loopback.
// The caller must invoke the returned function on shutdown.
func StartLocalViews(ctx context.Context, cache *appviews.Cache) (func(), error) {
	schema, err := LocalViews(cache)
	if err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:8803")
	if err != nil {
		return nil, err
	}
	run, cancel := context.WithCancel(ctx)
	mux := http.NewServeMux()
	mux.Handle("POST /graphql", Transport(run, schema))
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 12 * time.Second, IdleTimeout: 20 * time.Second, MaxHeaderBytes: 8192}
	var wg sync.WaitGroup
	wg.Go(func() {
		if e := srv.Serve(ln); e != nil && !errors.Is(e, http.ErrServerClosed) {
			log.Printf("state views: %v", e)
		}
	})

	return sync.OnceFunc(func() { cancel(); srv.Close(); wg.Wait() }), nil
}
