package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/extensions"
	"github.com/PFC-Validator/pledge-streamer/internal/comet"
	"github.com/PFC-Validator/pledge-streamer/internal/ingest"
	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"github.com/PFC-Validator/pledge-streamer/rollup"
)

type evalFunc func(context.Context, []byte) (json.RawMessage, error)

func (f evalFunc) Eval(ctx context.Context, b []byte) (json.RawMessage, error) { return f(ctx, b) }

func rollupDB(t *testing.T, heights ...int) (*store.Store, int64) {
	t.Helper()
	ctx := t.Context()
	db := temporaryArchive(t)
	id, err := db.EnsureLane(ctx, pin())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Pool().Exec(ctx, rollup.Schema); err != nil {
		t.Fatal(err)
	}
	for _, h := range heights {
		p := pair(pin().ChainID, h)
		b, err := comet.DecodeBlock(pin().ChainID, int64(h), p.Block, p.Results)
		if err != nil {
			t.Fatal(err)
		}
		if err = db.WriteBlocks(ctx, id, []store.Block{ingest.ProjectBlock(b)}); err != nil {
			t.Fatal(err)
		}
	}
	return db, id
}

func TestRollupAtomicOutbox(t *testing.T) {
	ctx := t.Context()
	db, id := rollupDB(t, 2, 3, 5)
	m := rollup.Module{Name: "counter", Version: 1, SHA256: hash(33), StartHeight: 2}
	var fail bool
	vm := evalFunc(func(ctx context.Context, raw []byte) (json.RawMessage, error) {
		var v struct {
			Height  int             `json:"height"`
			From    int             `json:"from_height"`
			State   json.RawMessage `json:"state"`
			Results json.RawMessage `json:"block_results"`
			Lane    string          `json:"lane"`
		}
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, err
		}
		if v.Lane != "phoenix-1" || v.From != 2 || len(v.Results) == 0 {
			return nil, fmt.Errorf("missing identity or results")
		}
		if v.Height == 2 && string(v.State) == "null" {
			return json.RawMessage(`{"state":1}`), nil
		}
		if v.Height != 3 || string(v.State) != "1" {
			return nil, fmt.Errorf("unexpected height or prior state")
		}
		// Postgres rejects a NUL in jsonb after inserting the summary. Neither
		// the attempted receipt nor the cursor update may survive the rollback.
		if fail {
			return json.RawMessage(`{"state":"\u0000","summary":{"n":2}}`), nil
		}
		return json.RawMessage(`{"state":0,"summary":{"n":2}}`), nil
	})
	bind := func() *rollup.Processor {
		p, err := rollup.Bind(ctx, db.Pool(), id, pin(), m, vm)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	p := bind()
	if next, ok, err := p.Step(ctx); err != nil || !ok || next != 3 {
		t.Fatal(next, ok, err)
	}
	fail = true
	if _, _, err := p.Step(ctx); err == nil {
		t.Fatal("missing rollback")
	}
	var count int
	if err := db.Pool().QueryRow(ctx, "SELECT count(*) FROM archive_receipts").Scan(&count); err != nil || count != 0 {
		t.Fatal(count, err)
	}
	for _, field := range []string{"start", "profile", "digest"} {
		changed := m
		switch field {
		case "start":
			changed.StartHeight++
		case "profile":
			changed.StoreProfile = "v1-" + hash(1)
		case "digest":
			changed.SHA256 = hash(34)
		}
		if _, err := rollup.Bind(ctx, db.Pool(), id, pin(), changed, vm); err == nil {
			t.Fatal("changed immutable pin", field)
		}
	}
	fail = false
	restarted := bind()
	var group sync.WaitGroup
	for _, processor := range []*rollup.Processor{p, restarted} {
		group.Go(func() {
			if next, _, err := processor.Step(ctx); err != nil || next != 4 {
				t.Errorf("step %d %v", next, err)
			}
		})
	}
	group.Wait()
	var receipt string
	if err := db.Pool().QueryRow(ctx, `SELECT receipt_id FROM archive_receipts
 WHERE from_height=2 AND through_height=3 AND summary='{"n":2}' AND block_hash=$1`, hash(3)).Scan(&receipt); err != nil || len(receipt) != 64 {
		t.Fatal(receipt, err)
	}
	if next, ok, err := restarted.Step(ctx); next != 4 || ok || err != nil {
		t.Fatal("skipped gap", next, ok, err)
	}
	if err := db.Pool().QueryRow(ctx, `SELECT count(*) FROM archive_aggregators WHERE receipt_from=4 AND state='0' AND next_height=4`).Scan(&count); err != nil || count != 1 {
		t.Fatal(count, err)
	}
	if err := db.Pool().QueryRow(ctx, `SELECT count(*) FROM live_cursors`).Scan(&count); err != nil || count != 0 {
		t.Fatal("touched live cursor", count, err)
	}
}

func TestRollupCaptureGateAndRetention(t *testing.T) {
	ctx := t.Context()
	db, id := rollupDB(t, 2, 3)
	m := rollup.Module{Name: "bank", Version: 1, SHA256: hash(42), StartHeight: 2, StoreProfile: "v1-" + hash(50)}
	vm := evalFunc(func(ctx context.Context, raw []byte) (json.RawMessage, error) {
		if !strings.Contains(string(raw), `"changes":[]`) {
			return nil, fmt.Errorf("missing capture")
		}
		return json.RawMessage(`{"state":null,"summary":{}}`), nil
	})
	p, err := rollup.Bind(ctx, db.Pool(), id, pin(), m, vm)
	if err != nil {
		t.Fatal(err)
	}
	if next, ok, err := p.Step(ctx); err != nil || ok || next != 2 {
		t.Fatal(next, ok, err)
	}
	if _, err = db.Pool().Exec(ctx, `INSERT INTO readnode_changes
 SELECT incarnation_id,height,block_hash,$1,'[]' FROM blocks`, m.StoreProfile); err != nil {
		t.Fatal(err)
	}
	if next, ok, err := p.Step(ctx); err != nil || !ok || next != 3 {
		t.Fatal(next, ok, err)
	}
	if _, err = db.Pool().Exec(ctx, `UPDATE archive_retention SET first_keep_month='2027-01-01'`); err != nil {
		t.Fatal(err)
	}
	if next, ok, err := p.Step(ctx); err != nil || ok || next != 3 {
		t.Fatal(next, ok, err)
	}
}

func TestRollupWasmWorker(t *testing.T) {
	db, id := rollupDB(t, 2, 3)
	// Small import-free fixture: allocate returns 64, decide returns the
	// length of the JSON decision in the first bytes of linear memory.
	out := []byte(`{"state":1,"summary":{"ok":true}}`)
	code := []byte{
		0, 97, 115, 109, 1, 0, 0, 0, 1, 12, 2, 96, 1, 127, 1, 127, 96, 2, 127, 127, 1, 126,
		3, 3, 2, 0, 1, 5, 3, 1, 0, 1, 7, 30, 3,
		6, 'm', 'e', 'm', 'o', 'r', 'y', 2, 0, 8, 'a', 'l', 'l', 'o', 'c', 'a', 't', 'e', 0, 0,
		6, 'd', 'e', 'c', 'i', 'd', 'e', 0, 1,
		10, 12, 2, 5, 0, 65, 192, 0, 11, 4, 0, 66, byte(len(out)), 11,
		11, byte(len(out) + 6), 1, 0, 65, 0, 11, byte(len(out)),
	}
	code = append(code, out...)
	path := filepath.Join(t.TempDir(), "observer.wasm")
	if err := os.WriteFile(path, code, 0600); err != nil {
		t.Fatal(err)
	}
	m := rollup.Module{Name: "simple", Version: 1, Path: path, SHA256: fmt.Sprintf("%x", sha256.Sum256(code)), StartHeight: 2}
	ctx := t.Context()
	vm, err := extensions.NewObserver(ctx, m.Path, m.SHA256)
	if err != nil {
		t.Fatal(err)
	}
	defer vm.Close(ctx)
	p, err := rollup.Bind(ctx, db.Pool(), id, pin(), m, vm)
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range []int64{2, 3} {
		if next, ok, err := p.Step(ctx); err != nil || !ok || next != h+1 {
			t.Fatal(next, ok, err)
		}
	}
	var count int
	if err = db.Pool().QueryRow(ctx, `SELECT count(*) FROM archive_receipts WHERE summary='{"ok":true}'`).Scan(&count); err != nil || count != 2 {
		t.Fatal(count, err)
	}
}

func TestCountReactor(t *testing.T) {
	path := os.Getenv("PLEDGE_COUNT_WASM")
	if path == "" {
		t.Skip("requires the built extensions/testdata/count reactor")
	}
	db, id := rollupDB(t, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11)
	code, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	manifest := filepath.Join(t.TempDir(), "rollup.json")
	modules := []rollup.Module{
		{Name: "count", Path: path, SHA256: fmt.Sprintf("%x", sha256.Sum256(code)), Version: 1, StartHeight: 2},
		{Name: "wrongpin", Path: path, SHA256: hash(7), Version: 1, StartHeight: 2},
	}
	raw, _ := json.Marshal(map[string]any{"schema": 1, "modules": modules})
	if err = os.WriteFile(manifest, raw, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PLEDGE_AGGREGATORS", manifest)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	w := &worker{db: db, id: id, src: &source{lane: pin()}}
	done := make(chan error, 1)
	go func() { done <- w.runRollups(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	for ctx.Err() == nil {
		current := w.aggregators.Load()
		if current != nil && len(current.modules) == 2 && current.modules[0].next.Load() == 12 && current.modules[1].failed.Load() {
			break
		}
		pause(ctx, 50*time.Millisecond)
	}
	var count int
	if err := db.Pool().QueryRow(ctx, `SELECT count(*) FROM archive_receipts
 WHERE name='count' AND from_height=2 AND through_height=11
 AND summary='{"blocks":10,"succeeded":0,"failed":0}'`).Scan(&count); err != nil || count != 1 {
		t.Fatal(count, err)
	}
}
