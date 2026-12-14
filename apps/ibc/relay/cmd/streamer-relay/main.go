package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay"
)

func main() {
	ready := flag.String("ready-url", "", "probe local IBC-only readiness and exit")
	path := flag.String("config", "", "worker config JSON")
	live := flag.Bool("broadcast", false, "allow signing only when the local config also enables broadcast")
	check := flag.Bool("check-standby", false, "verify one local standby checkpoint and IBC store proof, then exit")
	flag.Parse()
	if *ready != "" {
		u, err := url.Parse(*ready)
		if err != nil || u.Scheme != "http" || !net.ParseIP(u.Hostname()).IsLoopback() || u.Path != "/readyz" || u.User != nil || u.Port() == "" {
			os.Exit(1)
		}
		hc := http.Client{Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		r, e := hc.Get(*ready)
		if e != nil || r.StatusCode != 204 {
			os.Exit(1)
		}
		r.Body.Close()
		return
	}
	if *path == "" || flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	f, err := os.Open(*path)
	if err != nil {
		log.Fatal(err)
	}
	var cfg relay.Config
	dec := json.NewDecoder(f)
	dec.DisallowUnknownFields()
	if err = dec.Decode(&cfg); err != nil {
		log.Fatal(err)
	}
	if !errors.Is(dec.Decode(new(any)), io.EOF) {
		log.Fatal("trailing config data")
	}
	f.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *check {
		if *live {
			log.Fatal("standby and broadcast are mutually exclusive")
		}
		if err = relay.CheckStandby(ctx, cfg); err != nil {
			log.Fatal(err)
		}
		return
	}
	if err = relay.Run(ctx, cfg, *live); err != nil {
		log.Fatal(err)
	}
}
