package gqlapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/appviews"
	"github.com/PFC-Validator/pledge-streamer/archive"
	"github.com/PFC-Validator/pledge-streamer/internal/store"
	graphql "github.com/graph-gophers/graphql-go"
)

const testLP = "terra1h840qkh5pqmrvnt6d3m97slcl3q8k6czv67rrmnydp96xwda2afsghwnjr"

func viewFixture(t *testing.T) (*appviews.Cache, *appviews.Sample) {
	t.Helper()
	c := &appviews.Cache{Plan: &appviews.Plan{ChainID: "fixture", Slug: "fixture", Every: 1, Queries: []appviews.Request{
		{Name: "pool", Contract: testLP, Msg: json.RawMessage(`{"pool":{}}`)}, {Name: "token", Contract: testLP},
	}}}
	if err := c.Plan.Validate(); err != nil {
		t.Fatal(err)
	}
	h := appviews.Head{Height: 1, Hash: bytes.Repeat([]byte{0xaa}, 32), AppHash: bytes.Repeat([]byte{0xbb}, 32), Time: time.Now().UTC()}
	read := func(_ context.Context, _ appviews.Head, q appviews.Request) (json.RawMessage, error) {
		if q.Name == "pool" {
			return json.RawMessage(`{"shares":"123"}`), nil
		}
		return json.RawMessage(fmt.Sprintf(`{"cw20":%q,"symbol":"LP","symbolSource":"cw20.token_info"}`, testLP)), nil
	}
	s, err := c.Observe(t.Context(), h, read, func() bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	h.Height++
	if _, err = c.Observe(t.Context(), h, read, func() bool { return false }); err == nil || c.Latest() != s {
		t.Fatal("published mixed heights")
	}
	return c, s
}

func assertViews(t *testing.T, schema *graphql.Schema, source string) {
	t.Helper()
	r := schema.Exec(t.Context(), fmt.Sprintf(`{stateViewNames contractState(name:"pool",height:1){source height data} missing:contractState(name:"pool",height:2){height} other:contractState(name:"other"){data} tokenMetadata(cw20:%q){symbol decimals source}}`, testLP), "", nil)
	want := fmt.Sprintf(`{"stateViewNames":["pool","token"],"contractState":{"source":%q,"height":1,"data":"{\"shares\":\"123\"}"},"missing":null,"other":null,"tokenMetadata":{"symbol":"LP","decimals":null,"source":%q}}`, source, source)
	if len(r.Errors) != 0 || string(r.Data) != want {
		t.Fatal(r.Errors, string(r.Data))
	}
	if len(schema.Exec(t.Context(), `{contractState(name:"pool",msg:"other"){data}}`, "", nil).Errors) == 0 {
		t.Fatal("accepted arbitrary message")
	}
}
func TestStateViewsLocal(t *testing.T) {
	c, _ := viewFixture(t)
	schema, err := LocalViews(c)
	if err != nil {
		t.Fatal(err)
	}
	assertViews(t, schema, "embedded")
	c.Clear()
	if r := schema.Exec(t.Context(), `{contractState(name:"pool"){height}}`, "", nil); string(r.Data) != `{"contractState":null}` {
		t.Fatal(r)
	}
}
func TestStateViewsPostgres(t *testing.T) {
	ctx := t.Context()
	c, s := viewFixture(t)
	db, id, lane := fixtureDB(t)
	if err := db.WriteBlocks(ctx, id, []store.Block{{Height: 1, Hash: lane.AnchorHash, Header: json.RawMessage(`{"chain_id":"fixture"}`), Time: s.Time, Results: json.RawMessage(fmt.Sprintf(`{"app_hash":"%s","txs_results":null}`, strings.Repeat("B", 64)))}}); err != nil {
		t.Fatal(err)
	}
	a, err := archive.Attach(ctx, db.Pool().Config().ConnString(), lane.Slug, lane.ChainID, lane.Incarnation)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	for range 2 {
		if err = c.Plan.Persist(ctx, a, s); err != nil {
			t.Fatal(err)
		}
	}
	bad := *s
	bad.AppHash = bytes.Repeat([]byte{0xcc}, 32)
	if err = c.Plan.Persist(ctx, a, &bad); err == nil {
		t.Fatal("accepted another root")
	}
	path := filepath.Join(t.TempDir(), "views.json")
	b, _ := json.Marshal(c.Plan)
	if err = os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
	schema, err := HistoricalWithOptions(ctx, db.Pool(), id, Options{ViewPlan: path})
	if err != nil {
		t.Fatal(err)
	}
	assertViews(t, schema, "archive")
	lane.Incarnation++
	other, err := db.EnsureLane(ctx, lane)
	if err != nil {
		t.Fatal(err)
	}
	if v, e := c.Plan.Archived(ctx, a.Pool(), other, "pool", nil); e != nil || v != nil {
		t.Fatal("crossed fork", v, e)
	}
	c.Plan.Queries[0].Msg = json.RawMessage(`{"new":{}}`)
	if v, e := c.Plan.Archived(ctx, a.Pool(), id, "pool", nil); e != nil || v != nil {
		t.Fatal("crossed plans", v, e)
	}
}
