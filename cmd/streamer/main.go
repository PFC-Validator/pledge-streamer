// Command streamer follows a trusted Comet RPC. For direct CheckTx events
// use the embedded reader API in a node that exposes admission callbacks.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc"
	"github.com/PFC-Validator/pledge-streamer/internal/privatehttp"
	"github.com/PFC-Validator/pledge-streamer/reader"
	"golang.org/x/sync/errgroup"
)

func main() {
	if err := run(); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}
func run() error {
	var c reader.Config
	var urls []string
	l := &c.Lane
	flag.StringVar(&l.ChainID, "chain-id", "", "consensus chain ID")
	flag.StringVar(&l.Slug, "slug", "", "network name (defaults to chain ID)")
	flag.IntVar(&l.Incarnation, "incarnation", 1, "network generation")
	flag.Int64Var(&l.AnchorHeight, "anchor-height", 0, "first height to ingest")
	flag.StringVar(&l.AnchorHash, "anchor-hash", "", "trusted block ID at first height")
	routes := flag.String("ibc-routes", "", "optional JSON array of ICS-20 routes")
	flag.StringVar(&c.Manifest, "generators", os.Getenv("PLEDGE_SIGNAL_GENERATORS"), "optional local Wasm manifest")
	flag.Func("rpc", "trusted Comet RPC URL (repeatable)", func(s string) error { urls = append(urls, s); return nil })
	addr := flag.String("listen", "127.0.0.1:8798", "loopback listener for reader and archive handoff")
	flag.Parse()
	if *routes != "" {
		var list []ibc.Route
		raw, err := os.ReadFile(*routes)
		if err != nil || len(raw) > 64<<10 || json.Unmarshal(raw, &list) != nil || len(list) == 0 {
			return errors.New("invalid IBC route file")
		}
		c.IBCRoutes = list
	}
	if l.Slug == "" {
		l.Slug = l.ChainID
	}
	host, _, err := net.SplitHostPort(*addr)
	if err != nil || !net.ParseIP(host).IsLoopback() || len(urls) == 0 || flag.NArg() != 0 {
		return errors.New("use a numeric loopback listener and at least one --rpc")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	group, run := errgroup.WithContext(ctx)
	node, err := reader.New(run, c)
	if err != nil {
		return err
	}
	defer node.Close()
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	defer ln.Close()
	srv := http.Server{Handler: privatehttp.Guard(ln.Addr().String(), node.Handler()), ReadHeaderTimeout: 3 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 30 * time.Second}
	group.Go(func() error { return node.Follow(run, urls...) })
	group.Go(func() error {
		defer context.AfterFunc(run, func() { _ = srv.Close() })()
		err := srv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	})
	log.Printf("reader %s listening on %s", l.Slug, ln.Addr())
	return group.Wait()
}
