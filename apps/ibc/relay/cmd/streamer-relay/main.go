package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/PFC-Validator/pledge-streamer/apps/ibc/relay"
)

func main() {
	path := flag.String("config", "", "worker config JSON")
	live := flag.Bool("broadcast", false, "allow signing only when the local config also enables broadcast")
	check := flag.Bool("check-standby", false, "verify one local standby checkpoint and IBC store proof, then exit")
	flag.Parse()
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
