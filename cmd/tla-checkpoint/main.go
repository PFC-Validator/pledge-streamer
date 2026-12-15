// Command tla-checkpoint captures scoped Phoenix TLA state without a signer.
package main

import (
	"context"
	"flag"
	"fmt"
	"github.com/PFC-Validator/pledge-streamer/internal/tla/checkpoint"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	lcd := flag.String("lcd", "", "Phoenix LCD base URL")
	dir := flag.String("dir", "", "local checkpoint directory")
	height := flag.Int64("height", 0, "specific retained height, zero selects the tip")
	period := flag.Duration("every", 0, "delay between attempts, zero runs once")
	rate := flag.Int("rps", 3, "maximum requests per second")
	flag.Parse()
	if *dir == "" || *lcd == "" || *height < 0 || *period < 0 || *period > 0 && (*height != 0 || *period < time.Minute) || *rate < 1 || *rate > 20 {
		flag.Usage()
		os.Exit(2)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer cancel()
	for {
		run, stop := context.WithTimeout(ctx, 15*time.Minute)
		s, e := checkpoint.Collect(run, *lcd, *height, *rate)
		stop()
		if e == nil {
			var path string
			path, e = s.Save(*dir)
			if e == nil {
				fmt.Printf("height=%d hash=%s time=%s gaps=%d file=%s\n", s.Height, s.Hash, s.Time.UTC().Format(time.RFC3339Nano), len(s.Gaps), path)
			}
		}
		if e != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("height=%d uncollected: %v", s.Height, e)
			if *period == 0 {
				os.Exit(1)
			}
		}
		if *period == 0 {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(*period):
		}
	}
}
