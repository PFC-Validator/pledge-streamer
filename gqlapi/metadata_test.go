package gqlapi

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/store"
)

func TestArchiveMetadataBounds(t *testing.T) {
	r := &QueryResolver{}
	neg, large := int32(-1), int32(101)
	for _, args := range []struct{ After, Limit *int32 }{{&neg, nil}, {nil, &large}} {
		if _, err := r.Archive(t.Context(), args); err == nil {
			t.Error("invalid page accepted")
		}
	}
	for _, end := range []string{"bad", "2026-12-01", "2026-12-01T00:00:00Z", "2026-11-30T23:59:59Z", "2026-12-02T00:00:00.000001Z"} {
		if _, err := r.ArchiveSummary(t.Context(), struct{ From, Until string }{"2026-12-01T00:00:00Z", end}); err == nil {
			t.Errorf("invalid end accepted %s", end)
		}
	}
}

func TestArchiveMetadataEmpty(t *testing.T) {
	db, id := testDB(t)
	_, schema, err := New(db, id)
	if err != nil {
		t.Fatal(err)
	}
	res := schema.Exec(t.Context(), `{
  archive { slug chainId incarnation anchorHeight anchorHash firstHeight lastHeight liveNextHeight firstKeepMonth nextAfter coverage{startHeight} gaps{endHeight} }
  archiveSummary(from:"2026-11-01T00:00:00Z",until:"2026-11-02T00:00:00Z"){status blocks transactions gasUsed}
 }`, "", nil)
	if len(res.Errors) > 0 {
		t.Fatal(res.Errors)
	}
	for _, want := range []string{`"slug":"fixture"`, `"chainId":"fixture"`, `"coverage":[]`, `"gaps":[]`, `"firstHeight":null`, `"lastHeight":null`, `"nextAfter":null`, `"liveNextHeight":null`, `"firstKeepMonth":null`, `"status":"MISSING"`, `"blocks":null`, `"transactions":null`, `"gasUsed":null`} {
		if !strings.Contains(string(res.Data), want) {
			t.Errorf("missing %s in %s", want, res.Data)
		}
	}
}

func TestHistoricalWindow(t *testing.T) {
	ctx := t.Context()
	db, id, lane := fixtureDB(t)
	r := (&Root{db: db.Pool(), id: id}).Query()
	origin := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	hash := func(h int64) string {
		if h == 1 {
			return lane.AnchorHash
		}
		return fmt.Sprintf("%064x", h)
	}
	block := func(h int64) store.Block {
		b := store.Block{Height: h, Hash: hash(h), Header: json.RawMessage(`{"chain_id":"fixture"}`), Time: origin.Add(time.Duration(h-2) * time.Second), Results: json.RawMessage(`{"txs_results":null}`)}
		if h != 1 {
			b.ParentHash = hash(h - 1)
		}
		if h == 2 {
			b.Results = json.RawMessage(eventFixture)
			b.Transactions = []store.Transaction{{Raw: []byte("success"), GasWanted: 5000000000, GasUsed: 4000000000}, {Raw: []byte("failure"), Code: 5, GasWanted: 70, GasUsed: 30}}
		}
		return b
	}
	if err := db.WriteBlocks(ctx, id, []store.Block{block(1), block(2), block(3), block(6), block(9)}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.LiveNext(ctx, id, 4); err != nil {
		t.Fatal(err)
	}
	lane.Incarnation++
	other, err := db.EnsureLane(ctx, lane)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.WriteBlocks(ctx, other, []store.Block{block(1), block(2), block(3), block(4), block(5)}); err != nil {
		t.Fatal(err)
	}
	page := func(after int32) archiveMetadata {
		t.Helper()
		limit := int32(1)
		a, err := r.Archive(ctx, struct{ After, Limit *int32 }{&after, &limit})
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	a := page(0)
	if a.AnchorHash != strings.ToUpper(lane.AnchorHash) || *a.LiveNextHeight != 4 || *a.FirstHeight != 1 || *a.LastHeight != 9 || *a.NextAfter != 1 || len(a.Gaps) != 0 || len(a.Coverage) != 1 || a.Coverage[0] != (archiveRange{1, 3}) {
		t.Fatal(a)
	}
	a = page(*a.NextAfter)
	if *a.NextAfter != 6 || len(a.Gaps) != 1 || a.Gaps[0] != (archiveRange{4, 5}) || a.Coverage[0] != (archiveRange{6, 6}) {
		t.Fatal(a)
	}
	a = page(*a.NextAfter)
	if a.NextAfter != nil || len(a.Gaps) != 1 || a.Gaps[0] != (archiveRange{7, 8}) {
		t.Fatal(a)
	}
	if a := page(9); len(a.Gaps) > 0 || len(a.Coverage) > 0 || a.NextAfter != nil {
		t.Fatal(a)
	}

	window := func(from, to time.Duration, status string) archiveSummary {
		t.Helper()
		format := func(t time.Time) string { return t.Format(time.RFC3339Nano) }
		a, err := r.ArchiveSummary(ctx, struct{ From, Until string }{format(origin.Add(from).In(time.FixedZone("local", -6*3600))), format(origin.Add(to))})
		if err != nil || a.Status != status {
			t.Fatalf("from %v to %v expected %s: %+v %v", from, to, status, a, err)
		}
		return a
	}
	sec := time.Second
	sum := window(-sec, sec, "COMPLETE")
	if *sum.FirstHeight != 1 || *sum.LastHeight != 2 || *sum.Blocks != 2 || *sum.Transactions != 2 || *sum.Succeeded != 1 || *sum.Failed != 1 || *sum.GasUsed != "4000000030" || *sum.GasWanted != "5000000070" {
		t.Fatal(sum)
	}
	if sum = window(-sec, 0, "COMPLETE"); *sum.Blocks != 1 || *sum.Transactions != 0 || *sum.GasUsed != "0" {
		t.Fatal(sum)
	}
	if sum = window(time.Nanosecond, sec, "COMPLETE"); *sum.Blocks != 0 || sum.FirstHeight != nil || *sum.GasUsed != "0" {
		t.Fatal(sum)
	}
	if sum = window(2*sec, 4*sec, "MISSING"); sum.Blocks != nil || sum.GasWanted != nil {
		t.Fatal(sum)
	}
	if sum = window(0, 5*sec, "PARTIAL"); *sum.Blocks != 3 || *sum.Transactions != 2 {
		t.Fatal(sum)
	}
	window(7*sec, 8*sec, "PARTIAL")
	window(10*sec, 12*sec, "MISSING")
	if err := db.Maintain(ctx, origin.AddDate(4, 0, 0), 48); err != nil {
		t.Fatal(err)
	}
	if a = page(0); *a.FirstKeepMonth != "2026-12-01" || *a.FirstHeight != 2 || *a.LiveNextHeight != 4 {
		t.Fatal(a)
	}
	if sum = window(-sec, 0, "PRUNED"); sum.Blocks != nil || sum.Transactions != nil {
		t.Fatal(sum)
	}
	if sum = window(-sec, sec, "PARTIAL"); *sum.Blocks != 1 {
		t.Fatal(sum)
	}
	window(0, sec, "COMPLETE")
}
