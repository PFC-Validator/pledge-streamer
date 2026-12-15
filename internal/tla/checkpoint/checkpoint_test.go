package checkpoint

import (
	"context"
	"encoding/json"
	"github.com/jackc/pgx/v5"
	"golang.org/x/time/rate"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func fixture(h int64) Checkpoint {
	s := Checkpoint{Height: h, Hash: strings.Repeat("AB", 32), Time: time.Unix(1730000000+h, 0).UTC(), Groups: map[string]*Group{}, Registry: map[string]string{}}
	for _, name := range groups {
		a := "terra1" + name
		s.Registry["ASSET_STAKING__"+name] = a
		s.Groups[name] = &Group{Contract: a, Pools: map[string]*Pool{"cw20:lp": {Total: "101", Shares: "10", Stake: map[string]string{Compounder: "6", "direct": "4"}, Denom: "amp-" + name, Supply: "3", Owners: map[string]string{"direct": "1", "other": "2"}}}}
	}
	return s
}
func TestRegistryIsolation(t *testing.T) {
	s := fixture(1)
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	s.Groups["stable"].Contract = s.Groups["single"].Contract
	s.Registry["ASSET_STAKING__stable"] = s.Groups["single"].Contract
	if s.Validate() == nil {
		t.Fatal("duplicated staking contract")
	}
	s = fixture(1)
	s.Groups["bluechip"].Pools["cw20:lp"].Denom = "amp-stable"
	if s.Validate() == nil {
		t.Fatal("duplicated amp supply")
	}
}
func TestReconcile(t *testing.T) {
	p := fixture(1).Groups["stable"].Pools["cw20:lp"]
	r, e := Reconcile(p)
	if e != nil || len(r.Positions) != 2 || r.Positions["direct"] != (Position{"40", "20"}) || r.Positions["other"] != (Position{"0", "40"}) || r.Unattributed != "1" || r.Compounder != "60" {
		t.Fatal(r, e)
	}
	delete(p.Owners, "direct")
	if _, e = Reconcile(p); e == nil {
		t.Fatal("accepted missing holders")
	}
	p.Denom = ""
	p.Supply = ""
	p.Owners = nil
	r, e = Reconcile(p)
	if e != nil || r.Unattributed != "61" {
		t.Fatal(r, e)
	}
	p.Shares = "12"
	if _, e = Reconcile(p); e == nil {
		t.Fatal("accepted missing staking shares")
	}
}
func TestDurable(t *testing.T) {
	d := t.TempDir()
	s := fixture(2)
	f, e := s.Save(d)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.Save(d); e != nil {
		t.Fatal(e)
	}
	s.Hash = strings.Repeat("12", 32)
	if _, e = s.Save(d); e == nil {
		t.Fatal("conflicting height accepted")
	}
	got, e := Read(f)
	if e != nil || got.Hash == s.Hash {
		t.Fatal(e)
	}
}
func TestPinAndPagination(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-cosmos-block-height") != "2" {
			t.Error("no request pin")
		}
		if r.URL.Path != "/empty" {
			w.Header().Set("grpc-metadata-x-cosmos-block-height", strings.TrimPrefix(r.URL.Path, "/"))
		}
		w.Write([]byte("{}"))
	}))
	defer srv.Close()
	c := client{ctx: t.Context(), base: srv.URL, http: srv.Client(), height: 2, limit: rate.NewLimiter(rate.Inf, 1)}
	for _, p := range []string{"/empty", "/1", "/2"} {
		if e := c.get(p, &struct{}{}); (e == nil) != (p == "/2") {
			t.Fatal(p, e)
		}
	}
	if e := c.pages("next", func(string) (string, error) { return "next", nil }); e == nil {
		t.Fatal("accepted loop")
	}
	raw := []byte("\x00\x07terra1x\x00\x05cw20:lp")
	a, b, e := split(raw)
	if e != nil || a != "terra1x" || b != "cw20:lp" {
		t.Fatal(a, b, e)
	}
	for i := 0; i < len(raw)-1; i++ {
		if _, _, e = split(raw[:i]); e == nil {
			t.Fatal(i)
		}
	}
}
func TestClaimAndRewards(t *testing.T) {
	if f, e := parse([]byte(`[{"key":"action","value":"asset/set_asset_reward_distribution"}]`)); e != nil || f.Kind != "asset/set_asset_reward_distribution" {
		t.Fatal(f, e)
	}

	raw := []byte(`[{"key":"action","value":"asset/claim_rewards"},{"key":"assets","value":"a,b"},{"key":"reward_amount","value":"123"},{"key":"user","value":"owner"}]`)
	f, e := parse(raw)
	if e != nil || f.Asset != "" || f.Wallet != "owner" || f.Claim != "123" {
		t.Fatal(f, e)
	}
	f, e = parse([]byte(`[{"key":"action","value":"asset/update_rewards_callback"},{"key":"rewards","value":"native:d:33"}]`))
	if e != nil || f.Kind != "asset/update_rewards_callback" || f.Claim != "" {
		t.Fatal(f, e)
	}
}
func TestRepeatedFlowFields(t *testing.T) {
	f, err := parse([]byte(`[{"key":"action","value":"asset/update_rewards"},{"key":"amount","value":"1"},{"key":"amount","value":"2"}]`))
	if err != nil || f.Kind != "asset/update_rewards" {
		t.Fatal(f, err)
	}
	f, err = parse([]byte(`[{"key":"action","value":"asset/claim_rewards"},{"key":"user","value":"a"},{"key":"assets","value":"cw20:first"},{"key":"assets","value":"cw20:second"},{"key":"reward_amount","value":"1"}]`))
	if err != nil || f.Wallet != "a" || f.Asset != "" {
		t.Fatal(f, err)
	}
	if _, err = parse([]byte(`[{"key":"action","value":"asset/stake"},{"key":"amount","value":"1"},{"key":"amount","value":"2"},{"key":"user","value":"a"},{"key":"asset","value":"cw20:lp"},{"key":"share","value":"2"}]`)); err == nil {
		t.Fatal("ambiguous stake accepted")
	}
}
func TestProjection(t *testing.T) {
	dsn := os.Getenv("TLA_EMPTY_TEST_DATABASE")
	if dsn == "" {
		t.Skip("set TLA_EMPTY_TEST_DATABASE to an empty disposable PostgreSQL database")
	}
	ctx := t.Context()
	conn, e := pgx.Connect(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	defer conn.Close(context.Background())
	var empty bool
	if e = conn.QueryRow(ctx, "SELECT to_regnamespace('tla_shadow') IS NULL AND to_regclass('blocks') IS NULL").Scan(&empty); e != nil || !empty {
		t.Fatal("requires empty database")
	}
	if e = Install(ctx, conn); e != nil {
		t.Fatal(e)
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, e := conn.Exec(ctx, q, args...); e != nil {
			t.Fatal(e)
		}
	}
	exec(`CREATE TEMP TABLE incarnations(id bigint,chain_id text);
 INSERT INTO incarnations VALUES(1,'phoenix-1');
 CREATE TEMP TABLE blocks(incarnation_id bigint, height bigint,block_month date,block_hash bytea,block_time timestamptz,history_indexed bool);
 CREATE TEMP TABLE transactions(incarnation_id bigint,height bigint,block_month date,tx_index int,tx_hash bytea,result_code bigint);
 CREATE TEMP TABLE contract_events(incarnation_id bigint,height bigint,block_month date,tx_index int,event_index int,contract text,attributes jsonb,event_type text);`)
	exec("ALTER TABLE tla_shadow.pools DROP COLUMN single_asset")
	if err := Install(ctx, conn); err != nil {
		t.Fatal(err)
	}
	for _, h := range []int64{1, 3} {
		s := fixture(h)
		s.Gauge = json.RawMessage(`[{"period":1}]`)
		if h == 3 {
			s.Gauge = json.RawMessage(`[{"period":2}]`)
			s.Groups["stable"].Distribution = json.RawMessage(`[{"asset":{"cw20":"lp"},"distribution":"1"}]`)
		}
		s.Groups["single"].Pools[xAstro] = &Pool{Total: "1", Shares: "1", Stake: map[string]string{"holder": "1"}, Reserves: json.RawMessage("null"), SingleAsset: &SingleAsset{Kind: "ibc_voucher", Supply: "8", Custody: "2", State: json.RawMessage(xTrace)}}
		exec("INSERT INTO blocks VALUES(1,$1,'2024-10-01',decode($2,'hex'),$3,true)", h, s.Hash, s.Time)
		for range 2 {
			if e = Import(ctx, conn, 1, s); e != nil {
				t.Fatal(e)
			}
		}
	}
	var captured int
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM tla_shadow.pools WHERE reserves IS NULL AND single_asset->>'Kind'='ibc_voucher'").Scan(&captured); err != nil || captured != 2 {
		t.Fatal("single asset projection", captured, err)
	}
	if _, e = Advance(ctx, conn, 1); e == nil || !strings.Contains(e.Error(), "incomplete") {
		t.Fatal(e)
	}
	exec(`INSERT INTO blocks VALUES (1,2,'2024-10-01','abc',now(),true);
 INSERT INTO transactions VALUES(1,2,'2024-10-01',0,'ok',0),(1,2,'2024-10-01',1,'err',1)`)
	attrs := json.RawMessage(`[{"key":"action","value":"asset/stake"},{"key":"user","value":"a"},{"key":"asset","value":"cw20:lp"},{"key":"amount","value":"500"},{"key":"share","value":"512"}]`)
	for i := range 2 {
		exec("INSERT INTO contract_events VALUES(1,2,'2024-10-01',$1,2,'terra1stable',$2,'wasm')", i, attrs)
	}
	exec("UPDATE contract_events SET attributes=$1 WHERE tx_index=0", json.RawMessage(strings.Replace(string(attrs), "cw20:lp", "cw20:unknown", 1)))
	if ok, e := Advance(ctx, conn, 1); ok || e == nil || !strings.Contains(e.Error(), "absent from staking registry") {
		t.Fatal(ok, e)
	}
	var through int64
	if e := conn.QueryRow(ctx, "SELECT through_height FROM tla_shadow.ranges").Scan(&through); e != nil || through != 1 {
		t.Fatal(through, e)
	}
	exec("UPDATE contract_events SET attributes=$1 WHERE tx_index=0", attrs)
	if ok, e := Advance(ctx, conn, 1); !ok || e != nil {
		t.Fatal(ok, e)
	}
	if ok, e := Advance(ctx, conn, 1); ok || e != nil {
		t.Fatal(ok, e)
	}
	var count int
	if e = conn.QueryRow(ctx, "SELECT count(*) FROM tla_shadow.flows WHERE lp=500").Scan(&count); e != nil || count != 1 {
		t.Fatal(count, e)
	}

	// A fresh connection would lose the temporary archive fixtures. Publish
	// reads only durable tables, so verify cursor recovery after reconnecting.
	next, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close(context.Background())
	if h, err := Publish(ctx, next, 1); err != nil || h != 3 {
		t.Fatal(h, err)
	}
	if h, err := Publish(ctx, next, 1); err != nil || h != 0 {
		t.Fatal(h, err)
	}
	if err := Rebuild(ctx, next, 1, 2); err == nil {
		t.Fatal("missing height accepted")
	}
	if err := Rebuild(ctx, next, 1, 3); err != nil {
		t.Fatal(err)
	}
	var flows int
	if err := next.QueryRow(ctx, "select jsonb_array_length(report->'Flows') from tla_shadow.reports where height=3").Scan(&flows); err != nil || flows != 1 {
		t.Fatal(flows, err)
	}
	if err := Baseline(ctx, conn, 1, fixture(4)); err == nil {
		t.Fatal("unverified baseline")
	}
	for range 2 {
		if err := Baseline(ctx, conn, 1, fixture(1)); err != nil {
			t.Fatal(err)
		}
	}
	if err := next.QueryRow(ctx, "select count(*) from tla_shadow.ranges").Scan(&count); err != nil || count != 1 {
		t.Fatal(count, err)
	}

	var transition bool
	if e = next.QueryRow(ctx, `SELECT report#>>'{Gauge,0,period}'='2'
 AND report#>>'{PreviousGauge,0,period}'='1'
 AND report#>>'{Groups,stable,DistributionChanged}'='true'
 AND report#>>'{Groups,stable,EstimatedWeeklyLuna}' IS NULL
 FROM tla_shadow.reports WHERE height=3`).Scan(&transition); e != nil || !transition {
		t.Fatal("epoch transition", transition, e)
	}
}
