package gqlapi

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
)

const exampleProject = "../examples/graphql/verona-accounts.yaml"

func projectManifest(t *testing.T, old, replacement string) string {
	t.Helper()
	data, err := os.ReadFile(exampleProject)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "project.yaml")
	if err := os.WriteFile(path, []byte(strings.Replace(string(data), old, replacement, 1)), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestCompileProject(t *testing.T) {
	lane := store.Lane{Slug: "verona", ChainID: "xion-mainnet-1", Incarnation: 1, AnchorHeight: 27234900}
	p, err := LoadProject(exampleProject, "explorer", lane)
	if err != nil {
		t.Fatal(err)
	}
	s, _, err := p.Compile()
	if err != nil {
		t.Fatal(err)
	}
	if p.Path() != "/v1/verona/teams/explorer/accounts/graphql" {
		t.Fatal(p.Path())
	}
	if errs := s.Validate(`{indexStatus{throughHeight} accountRegistrations(creator:"x",first:5){nodes{address creator codeId height txHash}} feeGrantsUsed{nodes{sponsor}}}`); len(errs) != 0 {
		t.Fatal(errs)
	}
	for _, bad := range []string{"{tlaRewards{height}}", "{transactionHistory{next}}", "{accountRegistrations{nodes{authenticator}}}", `{accountRegistrations(codeId:"1"){nodes{height}}}`} {
		if len(s.Validate(bad)) == 0 {
			t.Fatal(bad)
		}
	}
	for _, bad := range [][2]string{
		{"address:", "height:"},
		{"code_id", "signature"},
		{"accountRegistrations", "__schema"},
		{"type: AccountRegistration", "type: Query"},
		{"success: true", "success: false"},
		{"chainId: xion-mainnet-1", "chainId: phoenix-1"},
		{"maxPageSize: 100", "maxPageSize: 101"},
		{"version: 1", "version: 1\nsql: SELECT 1"},
		{"creator]", "creator, creator]"},
		{"fromHeight: 27234900", "fromHeight: 1"},
		{"feeGrantsUsed", "accountRegistrations"},
	} {
		if _, err := LoadProject(projectManifest(t, bad[0], bad[1]), "explorer", lane); err == nil {
			t.Fatalf("accepted %v", bad)
		}
	}
}

func TestProjectIndex(t *testing.T) {
	ctx := t.Context()
	db, id, lane := fixtureLane(t, "verona", "xion-mainnet-1")
	config := db.Pool().Config()
	config.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	source, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	index, err := pgxpool.New(ctx, fixtureDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	path := projectManifest(t, "27234900", "1")
	open := func(owner string) *Project {
		p, err := LoadProject(path, owner, lane)
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Open(ctx, source, index); err != nil {
			t.Fatal(err)
		}
		return p
	}
	p := open("explorer")
	if err := p.Open(ctx, source, db.Pool()); err == nil {
		t.Fatal("accepted archive as projection storage")
	}
	if err := p.Open(ctx, db.Pool(), index); err == nil {
		t.Fatal("accepted writable archive")
	}
	changed := *p
	changed.digest = "different"
	if err := changed.Open(ctx, source, index); err == nil {
		t.Fatal("changed definition without version bump")
	}
	block := store.Block{Height: 1, Hash: lane.AnchorHash, Time: time.Now().UTC(), Header: json.RawMessage(`{"chain_id":"xion-mainnet-1"}`), Transactions: []store.Transaction{{Raw: []byte("one")}, {Raw: []byte("two"), Code: 1}},
		Results: json.RawMessage(`{"txs_results":[{"events":[
 {"type":"abstractaccount.v1.EventAccountRegistered","attributes":[{"key":"contract_addr","value":"alice"},{"key":"creator","value":"maker"}]},
 {"type":"abstractaccount.v1.EventAccountRegistered","attributes":[{"key":"contract_addr","value":"\"bob\""},{"key":"creator","value":"\"maker\""},{"key":"signature","value":"redacted"}]},
 {"type":"use_feegrant","attributes":[{"key":"granter","value":"sponsor"}]}]},
 {"code":"1","events":[{"type":"abstractaccount.v1.EventAccountRegistered","attributes":[]}]}]}`)}
	if err := db.WriteLive(ctx, id, block); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Step(ctx); err != nil {
		t.Fatal(err)
	}
	p = open("explorer")
	if more, err := p.Step(ctx); err != nil || more {
		t.Fatal(more, err)
	}
	s, _, err := p.Compile()
	if err != nil {
		t.Fatal(err)
	}
	query := `query($after:String,$creator:String){indexStatus{throughHeight} accountRegistrations(first:1,creator:$creator,after:$after){nodes{address codeId} pageInfo{hasNextPage endCursor}} feeGrantsUsed{nodes{sponsor beneficiary}}}`
	vars := map[string]any{"creator": "maker"}
	res := s.Exec(ctx, query, "", vars)
	if len(res.Errors) > 0 || !strings.Contains(string(res.Data), `"address":"bob"`) || !strings.Contains(string(res.Data), `"hasNextPage":true`) || !strings.Contains(string(res.Data), `"sponsor":"sponsor"`) {
		t.Fatal(res.Errors, string(res.Data))
	}
	var page struct {
		AccountRegistrations struct{ PageInfo projectPageInfo }
	}
	if err := json.Unmarshal(res.Data, &page); err != nil {
		t.Fatal(err)
	}
	if page.AccountRegistrations.PageInfo.EndCursor == nil {
		t.Fatal("missing cursor")
	}
	vars["after"] = *page.AccountRegistrations.PageInfo.EndCursor
	res = s.Exec(ctx, query, "", vars)
	if len(res.Errors) > 0 || !strings.Contains(string(res.Data), `"address":"alice"`) || !strings.Contains(string(res.Data), `"hasNextPage":false`) {
		t.Fatal(res.Errors, string(res.Data))
	}
	other := open("other")
	otherSchema, _, err := other.Compile()
	if err != nil {
		t.Fatal(err)
	}
	if len(otherSchema.Exec(ctx, query, "", vars).Errors) == 0 {
		t.Fatal("cross-owner cursor")
	}
	vars["creator"] = "different"
	if len(s.Exec(ctx, query, "", vars).Errors) == 0 {
		t.Fatal("cross-filter cursor")
	}
	if len(s.Exec(ctx, `{accountRegistrations(first:101){nodes{address}}}`, "", nil).Errors) == 0 {
		t.Fatal("page limit")
	}
	block.Height = 2
	block.ParentHash = block.Hash
	block.Hash = strings.Repeat("b", 64)
	block.Results = json.RawMessage(`{"txs_results":[{"events":[{"type":"use_feegrant","attributes":[]},{"type":"abstractaccount.v1.EventAccountRegistered","attributes":[]}]},{"code":1}]}`)
	if err := db.WriteLive(ctx, id, block); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Step(ctx); err == nil {
		t.Fatal("missing required attribute")
	}
	status, err := p.status(ctx)
	if err != nil || status.ThroughHeight != 1 || status.ArchiveHeight != 2 {
		t.Fatal(status, err)
	}
	var n int
	if err := index.QueryRow(ctx, "SELECT count(*) FROM project_events").Scan(&n); err != nil || n != 3 {
		t.Fatal(n, err)
	}
}

func TestProjectResumesAfterBatch(t *testing.T) {
	ctx := t.Context()
	db, id, lane := fixtureLane(t, "verona", "xion-mainnet-1")
	cfg := db.Pool().Config()
	cfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	source, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	index, err := pgxpool.New(ctx, fixtureDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	path := projectManifest(t, "27234900", "1")
	open := func() *Project {
		p, err := LoadProject(path, "explorer", lane)
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Open(ctx, source, index); err != nil {
			t.Fatal(err)
		}
		return p
	}
	p := open()
	b := store.Block{Time: time.Now().UTC(), Hash: lane.AnchorHash, Header: json.RawMessage(`{"chain_id":"xion-mainnet-1"}`), Results: json.RawMessage(`{"txs_results":null}`)}
	for i := 1; i <= batchHeights+1; i++ {
		b.Height = int64(i)
		if err := db.WriteLive(ctx, id, b); err != nil {
			t.Fatal(err)
		}
		b.ParentHash, b.Hash = b.Hash, fmt.Sprintf("%064x", i)
		b.Time = b.Time.Add(time.Second)
	}
	if p.Ready(ctx) {
		t.Fatal("empty projection marked ready")
	}
	if more, err := p.Step(ctx); err != nil || !more {
		t.Fatal(more, err)
	}
	resumed := open()
	if more, err := resumed.Step(ctx); err != nil || more {
		t.Fatal(more, err)
	}
	s, err := resumed.status(ctx)
	if err != nil || s.ThroughHeight != batchHeights+1 || !resumed.Ready(ctx) {
		t.Fatal(s, err)
	}
}

func TestCustomProjectSchema(t *testing.T) {
	lane := store.Lane{Slug: "verona", ChainID: "xion-mainnet-1", Incarnation: 1, AnchorHeight: 1}
	file := filepath.Join(t.TempDir(), "wallet.yaml")
	manifest := `apiVersion: pledge/v1
name: wallet
version: 2
source: {slug: verona, chainId: xion-mainnet-1, incarnation: 1, fromHeight: 1}
collections:
- name: sponsorships
  type: Sponsorship
  input: transactionEvents
  where: {success: true, eventType: use_feegrant}
  fields:
    wallet: {attribute: grantee, type: String}
  filters: [wallet]
  maxPageSize: 10
`
	if err := os.WriteFile(file, []byte(manifest), 0600); err != nil {
		t.Fatal(err)
	}
	project, err := LoadProject(file, "wallet-team", lane)
	if err != nil {
		t.Fatal(err)
	}
	schema, _, err := project.Compile()
	if err != nil {
		t.Fatal(err)
	}
	if project.Path() != "/v2/verona/teams/wallet-team/wallet/graphql" {
		t.Fatal(project.Path())
	}
	if errs := schema.Validate(`{sponsorships(wallet:"abc"){nodes{wallet txHash}}}`); len(errs) > 0 {
		t.Fatal(errs)
	}
	if len(schema.Validate(`{accountRegistrations{nodes{address}}}`)) == 0 {
		t.Fatal("another project's field leaked")
	}
}
