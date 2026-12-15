// Command tla-index imports height-ordered observations into an opt-in shadow schema.
package main

import (
	"context"
	"flag"
	"fmt"
	"github.com/PFC-Validator/pledge-streamer/internal/tla/checkpoint"
	"github.com/jackc/pgx/v5"
	"log"
	"os"
	"time"
)

func main() {
	id := flag.Int64("incarnation", 0, "Phoenix incarnation database ID")
	install := flag.Bool("install", false, "install the optional tla_shadow schema")
	compare := flag.String("compare", "", "published current.json for a shadow comparison without database access")
	limit := flag.Int("batches", 10, "maximum 1000-block batches to process")
	flag.Parse()
	if *compare != "" {
		if flag.NArg() != 1 {
			log.Fatal("pass one checkpoint to compare")
		}
		s, e := checkpoint.Read(flag.Arg(0))
		if e != nil {
			log.Fatal(e)
		}
		if e = checkpoint.Compare(s, *compare, os.Stdout); e != nil {
			log.Fatal(e)
		}
		return
	}
	if *id < 1 || os.Getenv("DATABASE_URL") == "" || *limit < 1 {
		flag.Usage()
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	conn, e := pgx.Connect(ctx, os.Getenv("DATABASE_URL"))
	if e != nil {
		log.Fatal("PostgreSQL connection failed")
	}
	defer conn.Close(ctx)
	if *install {
		if e = checkpoint.Install(ctx, conn); e != nil {
			log.Fatal(e)
		}
	}
	for _, path := range flag.Args() {
		s, e := checkpoint.Read(path)
		if e != nil {
			log.Fatal(e)
		}
		if e = checkpoint.Import(ctx, conn, *id, s); e != nil {
			log.Fatal(e)
		}
		fmt.Printf("imported height=%d gaps=%d\n", s.Height, len(s.Gaps))
	}
	for range *limit {
		ok, e := checkpoint.Advance(ctx, conn, *id)
		if e != nil {
			log.Fatal(e)
		}
		if !ok {
			return
		}
	}
}
