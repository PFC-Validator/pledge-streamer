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
	dir := flag.String("dir", "", "read immutable collector directory including repaired/ overrides")
	reports := flag.Bool("reports", false, "build versioned chain reports for complete intervals")
	baseline := flag.String("baseline", "", "import one sparse historical reference without asserting flow coverage")
	rebuild := flag.Int64("rebuild", 0, "recompute a closed report at exactly this height")
	flag.Parse()
	if *dir != "" && (flag.NArg() != 0 || *compare != "") {
		log.Fatal("use -dir without positional files or -compare")
	}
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
	if *baseline != "" {
		s, err := checkpoint.Read(*baseline)
		if err != nil {
			log.Fatal(err)
		}
		if err = checkpoint.Baseline(ctx, conn, *id, s); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("baseline height=%d gaps=%d\n", s.Height, len(s.Gaps))
	}
	if *rebuild != 0 {
		if e = checkpoint.Rebuild(ctx, conn, *id, *rebuild); e != nil {
			log.Fatal(e)
		}
		fmt.Printf("rebuilt height=%d\n", *rebuild)
		return
	}
	paths := flag.Args()
	if *dir != "" {
		var last int64
		if e = conn.QueryRow(ctx, "SELECT coalesce(max(height),0) FROM tla_shadow.checkpoints WHERE incarnation=$1", *id).Scan(&last); e != nil {
			log.Fatal(e)
		}
		paths, e = discover(*dir, last, *limit)
		if e != nil {
			log.Fatal(e)
		}
	}
	for _, path := range paths {
		var s checkpoint.Checkpoint
		if *dir != "" {
			s, e = readNamed(path)
		} else {
			s, e = checkpoint.Read(path)
		}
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
			break
		}
	}

	var first, latest, through int64
	if e = conn.QueryRow(ctx, `SELECT coalesce(min(height),0),coalesce(max(height),0),coalesce((SELECT min(through_height) FROM tla_shadow.ranges WHERE incarnation=$1 AND through_height<upper_height),max(height),0) FROM tla_shadow.checkpoints WHERE incarnation=$1`, *id).Scan(&first, &latest, &through); e != nil {
		log.Fatal(e)
	}
	fmt.Printf("first=%d latest=%d through=%d\n", first, latest, through)
	if *reports {
		for range *limit {
			h, e := checkpoint.Publish(ctx, conn, *id)
			if e != nil {
				log.Fatal(e)
			}
			if h == 0 {
				break
			}
			fmt.Printf("report height=%d\n", h)
		}
	}
}
