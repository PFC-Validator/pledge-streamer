package reader

import (
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/comet"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestWindowIdentityAndResume(t *testing.T) {
	url := os.Getenv("PLEDGE_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set PLEDGE_TEST_DATABASE_URL")
	}
	ctx := t.Context()
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 1
	cfg.ConnConfig.RuntimeParams["search_path"] = "pg_temp"
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec(ctx, strings.ReplaceAll(WindowSchema, "CREATE TABLE", "CREATE TEMP TABLE")); err != nil {
		t.Fatal(err)
	}
	lane := journalLane()
	w, h, err := OpenWindow(ctx, db, lane)
	if err != nil || h != nil {
		t.Fatal(h, err)
	}
	b := comet.Block{Height: lane.AnchorHeight, Hash: lane.AnchorHash, Time: time.Now(), Results: []byte(`{"value":"\\u0000"}`)}
	if err = w.Append(ctx, b, b.Time, "stream"); err != nil {
		t.Fatal(err)
	}
	if err = w.Append(ctx, b, b.Time, "stream"); !errors.Is(err, ErrSlotConflict) {
		t.Fatal(err)
	}
	_, h, err = OpenWindow(ctx, db, lane)
	if err != nil || h == nil || h.Cursor().Height != b.Height {
		t.Fatal(h, err)
	}
	lane.Slug = "other"
	if _, _, err = OpenWindow(ctx, db, lane); err == nil {
		t.Fatal("accepted another fork")
	}
}
