package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/PFC-Validator/pledge-streamer/archivefeed"
	"github.com/PFC-Validator/pledge-streamer/comet"
	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"github.com/jackc/pgx/v5"
)

func hash(h int) string { return fmt.Sprintf("%064x", h) }
func pin() store.Lane {
	return store.Lane{Slug: "phoenix-1", ChainID: "phoenix-1", AnchorHeight: 2, AnchorHash: hash(2), Incarnation: 1}
}
func pair(chain string, h int) archivefeed.Pair {
	block := fmt.Sprintf(`{"block_id":{"hash":%q},"block":{"header":{"chain_id":%q,"height":"%d","time":"2026-11-01T00:00:%02dZ","last_block_id":{"hash":%q}}}}`, hash(h), chain, h, h, hash(h-1))
	results := fmt.Sprintf(`{"height":"%d","app_hash":"%s","txs_results":[]}`, h, base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{byte(h)}, 32)))
	return archivefeed.Pair{Block: json.RawMessage(block), Results: json.RawMessage(results)}
}
func rpcServer(t *testing.T, chain string) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h, _ := strconv.Atoi(r.URL.Query().Get("height"))
		p := pair(chain, h)
		switch r.URL.Path {
		case "/block":
			fmt.Fprintf(w, `{"result":%s}`, p.Block)
		case "/block_results":
			fmt.Fprintf(w, `{"result":%s}`, p.Results)
		case "/status":
			fmt.Fprintf(w, `{"result":{"node_info":{"network":%q},"sync_info":{"latest_block_height":"4"}}}`, chain)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}
func TestStandalonePledgeAndAnchor(t *testing.T) {
	lane := pin()
	endpoints := []comet.EndpointConfig{{URL: rpcServer(t, "pledgeway-rehearsal-1").URL, RequestsPerSecond: 100}}
	if _, err := newSource(lane, "", true, false, nil); err == nil {
		t.Fatal("standalone mode requires an endpoint")
	}
	if _, err := newSource(lane, "http://127.0.0.1:8798", true, false, endpoints); err == nil {
		t.Fatal("accepted ambiguous source")
	}
	unpinned := lane
	unpinned.AnchorHash = ""
	if _, err := newSource(unpinned, "", true, false, endpoints); err == nil {
		t.Fatal("accepted unpinned Phoenix")
	}
	phoenix, err := newSource(lane, "", true, false, []comet.EndpointConfig{{URL: rpcServer(t, "phoenix-1").URL, RequestsPerSecond: 100}})
	if err != nil {
		t.Fatal(err)
	}
	if h, err := phoenix.head(t.Context()); err != nil || h.Lane != lane || h.LiveFrom != 2 {
		t.Fatal(h, err)
	}
	if b, err := phoenix.Block(t.Context(), 2); err != nil || b.Hash != hash(2) {
		t.Fatal(b, err)
	}
	for _, slug := range []string{"pledge-1", "pledge-2", "pledge-3"} {
		lane.Slug = slug
		lane.ChainID = "pledgeway-rehearsal-1"
		src, err := newSource(lane, "", true, false, endpoints)
		if err != nil {
			t.Fatal(err)
		}
		h, err := src.head(t.Context())
		if err != nil || h.Tip != 4 || h.Lane != lane || h.LiveFrom != 2 {
			t.Fatal(h, err)
		}
		b, err := src.Block(t.Context(), 2)
		if err != nil || b.Hash != hash(2) {
			t.Fatal(b.Hash, err)
		}
	}
	lane.AnchorHash = hash(99)
	src, err := newSource(lane, "", true, false, endpoints)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := src.head(t.Context()); err == nil {
		t.Fatal("mismatching anchor accepted")
	}
	for _, slug := range []string{"thorchain", "injective-1", "pledge-4", "osmosis-1"} {
		lane.Slug = slug
		if _, err := newSource(lane, "", true, false, endpoints); err == nil {
			t.Fatalf("unsupported %s", slug)
		}
	}
}

func TestSourceLimitsAndPrunedRecovery(t *testing.T) {
	head := archivefeed.Head{Lane: pin(), Base: 2, Tip: 4, LiveFrom: 3}
	head.Lane.Slug = "pledge-2"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/head":
			json.NewEncoder(w).Encode(head)
		case "/v1/block/1":
			w.WriteHeader(410)
		case "/v1/block/2":
			w.WriteHeader(503)
		case "/v1/block/3":
			json.NewEncoder(w).Encode(pair("pledge-1", 3))
		case "/v1/block/4":
			json.NewEncoder(w).Encode(pair("phoenix-1", 4))
		}
	}))
	defer srv.Close()
	src, err := newSource(pin(), srv.URL, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if _, err := src.head(ctx); err == nil {
		t.Fatal("wrong source")
	}
	if _, err := src.Block(ctx, 1); !errors.Is(err, errPruned) {
		t.Fatal(err)
	}
	src, err = newSource(pin(), srv.URL, false, false, []comet.EndpointConfig{{URL: rpcServer(t, "phoenix-1").URL, RequestsPerSecond: 100}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := src.Block(ctx, 1); err != nil {
		t.Fatal(err)
	}
	for _, h := range []int64{2, 3} {
		if _, err := src.Block(ctx, h); err == nil {
			t.Fatal("unexpected fallback", h)
		}
	}
	if err := src.get(ctx, "/v1/block/4", 10, new(archivefeed.Pair)); err == nil {
		t.Fatal("limit ignored")
	}
	if _, err := src.Block(ctx, 4); err != nil {
		t.Fatal(err)
	}
}
func TestStall(t *testing.T) {
	w := new(worker)
	if w.healthy(200) {
		t.Fatal("empty worker")
	}
	w.tip.Store(5)
	w.progress.Store(150)
	w.checked.Store(190)
	if !w.healthy(200) || w.healthy(241) {
		t.Fatal("progress ignored")
	}
	w.progress.Store(248)
	if w.healthy(251) {
		t.Fatal("no source")
	}
}

func temporaryArchive(t *testing.T) *store.Store {
	t.Helper()
	dsn := os.Getenv("PLEDGE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires PostgreSQL")
	}
	ctx := t.Context()
	admin, err := store.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	schema := "worker_" + strings.ToLower(rand.Text())
	q := pgx.Identifier{schema}.Sanitize()
	if _, err = admin.Pool().Exec(ctx, "CREATE SCHEMA "+q); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Pool().Exec(context.Background(), "DROP SCHEMA "+q+" CASCADE") })
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	vals := u.Query()
	vals.Set("search_path", schema)
	u.RawQuery = vals.Encode()
	db, err := store.Open(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err = db.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Pool().Exec(ctx, captureSchema); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestResumableArchiveAndCapture(t *testing.T) {
	ctx := t.Context()
	db := temporaryArchive(t)
	head := archivefeed.Head{Lane: pin(), Base: 1, Tip: 5, LiveFrom: 3, Profile: "bank"}
	id, err := db.EnsureLane(ctx, head.Lane)
	if err != nil {
		t.Fatal(err)
	}
	var gap, badRoot atomic.Bool
	gap.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/head":
			json.NewEncoder(w).Encode(head)
		case "/v1/changes":
			id, _ := hex.DecodeString(hash(4))
			root := bytes.Repeat([]byte{4}, 32)
			if badRoot.Load() {
				root[0] = 1
			}
			json.NewEncoder(w).Encode(archivefeed.Capture{Profile: "bank", Height: 4, Hash: id, Root: root, Changes: json.RawMessage("[]")})
		default:
			h, _ := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/v1/block/"))
			if h == 1 || gap.Load() && h == 4 {
				w.WriteHeader(503)
				return
			}
			json.NewEncoder(w).Encode(pair(head.Lane.ChainID, h))
		}
	}))
	defer srv.Close()
	src, err := newSource(pin(), srv.URL, false, false, []comet.EndpointConfig{{URL: rpcServer(t, "phoenix-1").URL, RequestsPerSecond: 100}})
	if err != nil {
		t.Fatal(err)
	}
	w := &worker{src: src, id: id, db: db}
	if _, err := w.step(ctx, head); err == nil || w.saved.Load() != 3 {
		t.Fatal("missed gap", err, w.saved.Load())
	}
	if done, err := w.capture(ctx, head); done || err != nil {
		t.Fatal("early capture", err)
	}
	// The native snapshot starts at 2. Do not skip a missing response at 1.
	if err := w.backfill(ctx, fillSource{native: src}, 1, 2); err == nil {
		t.Fatal("native gap ignored")
	}
	fill, err := src.historical(1, 2, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.backfill(ctx, fill, 1, 2); err != nil {
		t.Fatal(err)
	}
	if n, err := db.LiveNext(ctx, id, 3); err != nil || n != 4 {
		t.Fatal("fill changed cursor", n, err)
	}
	gap.Store(false)
	w = &worker{src: src, id: id, db: db}
	if more, err := w.step(ctx, head); more || err != nil || w.saved.Load() != 5 {
		t.Fatal("failed resume", err)
	}
	for range 2 {
		if done, err := w.capture(ctx, head); !done || err != nil {
			t.Fatal("replay", err)
		}
	}
	badRoot.Store(true)
	if _, err := w.capture(ctx, head); err == nil {
		t.Fatal("accepted wrong state root")
	}
	ranges, err := db.Coverage(ctx, id)
	if err != nil || len(ranges) != 1 || ranges[0] != (store.Range{Start: 1, End: 5}) {
		t.Fatal(ranges, err)
	}
}

func TestHistoricalRPCIsBoundedAndIsolated(t *testing.T) {
	lane := pin()
	lane.AnchorHeight = 5
	lane.AnchorHash = hash(5)
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		switch r.URL.Path {
		case "/v1/block/5":
			json.NewEncoder(w).Encode(pair("pledge-2", 5))
		default:
			w.WriteHeader(503)
		}
	}))
	defer srv.Close()
	rpc := rpcServer(t, lane.ChainID)
	makeSource := func(l store.Lane, enabled bool) *source {
		var endpoints []comet.EndpointConfig
		if enabled {
			endpoints = []comet.EndpointConfig{{URL: rpc.URL, RequestsPerSecond: 100}}
		}
		s, err := newSource(l, srv.URL, false, false, endpoints)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := makeSource(lane, true)
	for _, tc := range [][3]int64{{0, 0, 1}, {0, 4, 1}, {1, 0, 1}, {1, 4, 0}, {2, 4, 1}, {1, 3, 4}, {1, 6, 5}, {1, 6, 6}} {
		if _, err := s.historical(tc[0], tc[1], tc[2]); err == nil {
			t.Fatal("invalid bounds", tc)
		}
	}
	if _, err := makeSource(lane, false).historical(1, 5, 3); err == nil {
		t.Fatal("missing RPC accepted")
	}
	other := lane
	other.Slug, other.ChainID = "pledge-1", "pledgeway-rehearsal-1"
	if _, err := makeSource(other, true).historical(1, 5, 3); err == nil {
		t.Fatal("Pledge accepted")
	}
	fill, err := s.historical(2, 5, 3)
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range []int64{2, 3} {
		if b, err := fill.Block(t.Context(), h); err != nil || b.Height != h {
			t.Fatal(b.Height, err)
		}
	}
	if calls.Load() != 0 {
		t.Fatal("historical range used native reader")
	}
	for _, h := range []int64{1, 4, 5} {
		if _, err := fill.Block(t.Context(), h); err == nil {
			t.Fatal("used RPC outside range", h)
		}
	}
	if _, err := s.Block(t.Context(), 3); err == nil {
		t.Fatal("live request used historical RPC")
	}
	if calls.Load() != 4 {
		t.Fatal("unexpected native calls", calls.Load())
	}
	lane.AnchorHash = hash(90)
	wrong, err := makeSource(lane, true).historical(2, 5, 3)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wrong.Block(t.Context(), 3); err == nil {
		t.Fatal("accepted incorrect RPC checkpoint")
	}
}

func TestStandalonePhoenixCursor(t *testing.T) {
	ctx := t.Context()
	db := temporaryArchive(t)
	lane := pin()
	id, err := db.EnsureLane(ctx, lane)
	if err != nil {
		t.Fatal(err)
	}
	src, err := newSource(lane, "", true, false, []comet.EndpointConfig{{URL: rpcServer(t, lane.ChainID).URL, RequestsPerSecond: 500}})
	if err != nil {
		t.Fatal(err)
	}
	first, err := src.head(ctx)
	if err != nil {
		t.Fatal(err)
	}
	w := &worker{src: src, id: id, db: db}
	if more, err := w.step(ctx, first); err != nil || more || w.saved.Load() != 4 {
		t.Fatal(more, err, w.saved.Load())
	}
	if err := w.backfill(ctx, fillSource{native: src}, 1, 1); err != nil {
		t.Fatal(err)
	}
	if next, err := db.LiveNext(ctx, id, 1); err != nil || next != 5 {
		t.Fatal("fill affected cursor", next, err)
	}
	covered, err := db.Coverage(ctx, id)
	if err != nil || len(covered) != 1 || covered[0] != (store.Range{Start: 1, End: 4}) {
		t.Fatal(covered, err)
	}
}

func TestStandaloneAGEOptIn(t *testing.T) {
	lane := pin()
	endpoints := []comet.EndpointConfig{{URL: rpcServer(t, lane.ChainID).URL, RequestsPerSecond: 500}}
	for _, enabled := range []bool{false, true} {
		src, err := newSource(lane, "", true, enabled, endpoints)
		if err != nil {
			t.Fatal(err)
		}
		h, err := src.head(t.Context())
		if err != nil || h.AGE != enabled {
			t.Fatalf("age=%t got %t, err=%v", enabled, h.AGE, err)
		}
	}
	if _, err := newSource(lane, "http://127.0.0.1:8798", false, true, nil); err == nil {
		t.Fatal("native source accepted standalone override")
	}
}

func TestInternalReaderPin(t *testing.T) {
	old := readerServices
	defer func() { readerServices = old }()
	readerServices = "demo=http://source.test:9123,other=http://two.test:9123"
	if _, err := readerOrigin("demo", "http://source.test:9123"); err != nil {
		t.Fatal(err)
	}
	for _, origin := range []string{"http://two.test:9123", "http://source.test:9123/", "https://other.test", "http://source.test:9124"} {
		if _, err := readerOrigin("demo", origin); err == nil {
			t.Fatal(origin)
		}
	}
}
