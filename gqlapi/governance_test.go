package gqlapi

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/comet"
	"github.com/PFC-Validator/pledge-streamer/internal/ingest"
	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"google.golang.org/protobuf/encoding/protowire"
)

func TestGovernanceBounds(t *testing.T) {
	_, s, err := New(nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`votes(proposalId:"0")`, `votes(proposalId:"012")`, `votes(proposalId:"18446744073709551616")`,
		`votes(voter:"alice",sender:"bob")`, `votes(limit:101)`, `proposals(minHeight:3,maxHeight:2)`,
		`proposals(before:"4:1")`, `proposals(before:"4:1:1junk")`, `proposals(before:"4:-1:2")`,
		`contractExecutions(contract:"")`, `contractExecutions(contract:"bad!",sender:"a")`,
	} {
		if r := s.Exec(t.Context(), "{"+q+"{next}}", "", nil); len(r.Errors) == 0 {
			t.Error("accepted", q)
		}
	}
}

func govBytes(n protowire.Number, data ...[]byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(nil, n, protowire.BytesType), joinGov(data...))
}
func govText(n protowire.Number, text string) []byte { return govBytes(n, []byte(text)) }
func govNum(n protowire.Number, value uint64) []byte {
	return protowire.AppendVarint(protowire.AppendTag(nil, n, protowire.VarintType), value)
}
func joinGov(parts ...[]byte) []byte {
	var raw []byte
	for _, part := range parts {
		raw = append(raw, part...)
	}
	return raw
}
func govAny(url string, body ...[]byte) []byte {
	return govBytes(1, govText(1, url), govBytes(2, body...))
}

func TestGovernanceUnprojected(t *testing.T) {
	const weighted = "/cosmos.gov.v1beta1.MsgVoteWeighted"
	raw := govBytes(1, govAny(weighted, govNum(1, 8), govText(2, "voter"), govBytes(3, govNum(1, 2), govText(2, "250000000000000000"))))
	x := archiveAction{TypeURL: weighted}
	x.decode(raw, nil)
	if !x.Decoded || len(x.Options) != 1 || x.Options[0].Weight != "0.250000000000000000" {
		t.Fatal(x)
	}
	for _, bad := range [][]byte{{0xff}, govBytes(1, govAny("other", govNum(1, 8), govText(2, "voter")))} {
		x = archiveAction{TypeURL: weighted}
		x.decode(bad, nil)
		if x.Decoded || x.ProposalID != nil || x.Voter != nil {
			t.Fatal("decoded unavailable or misindexed body", x)
		}
	}
	unindexed := []byte(`[{"type":"submit_proposal","attributes":[{"key":"proposal_id","value":"42"}]}]`)
	if submittedID(unindexed, 0) != nil {
		t.Fatal("attributed unindexed submission")
	}
}

func TestPostgresGovernance(t *testing.T) {
	db, id, lane := fixtureDB(t)
	ctx := t.Context()
	// Exercise the actual archive projection. It retains only @type for
	// MsgSubmitProposal and MsgVoteWeighted, even when the tx succeeds.
	const gov = "/cosmos.gov.v1."
	const beta = "/cosmos.gov.v1beta1."
	const exec = "/cosmwasm.wasm.v1.MsgExecuteContract"
	contract := func(sender, name string) []byte {
		return govAny(exec, govText(1, sender), govText(2, name), govText(3, `{"update":{}}`))
	}
	raw := govBytes(1,
		govAny(gov+"MsgSubmitProposal", govAny("/cosmos.bank.v1beta1.MsgSend"), govText(3, "alice"), govText(4, "ref"), govText(5, "Title"), govText(6, "Summary"), govNum(7, 1)),
		govAny(beta+"MsgSubmitProposal", govAny(beta+"TextProposal", govText(1, "Old"), govText(2, "Details")), govText(3, "bob")),
		govAny(beta+"MsgVote", govNum(1, 42), govText(2, "alice"), govNum(3, 1)),
		govAny(gov+"MsgVote", govNum(1, 41), govText(2, "bob"), govNum(3, 3)),
		govAny(gov+"MsgVoteWeighted", govNum(1, 42), govText(2, "alice"),
			govBytes(3, govNum(1, 1), govText(2, "0.25")), govBytes(3, govNum(1, 2), govText(2, "0.75")), govText(4, "revision")),
		contract("alice", "counter"), contract("bob", "registry"))
	results := json.RawMessage(`{"txs_results":[{"code":0,"events":[
		{"type":"submit_proposal","attributes":[{"key":"msg_index","value":"1"},{"key":"proposal_id","value":"42"}]},
		{"type":"submit_proposal","attributes":[{"key":"msg_index","value":"0"},{"key":"proposal_id","value":"18446744073709551615"}]},
		{"type":"submit_proposal","attributes":[{"key":"msg_index","value":"0"},{"key":"voting_period_start","value":"7"}]}
	]},{"code":5,"events":[]}]}`)
	b := ingest.ProjectBlock(comet.Block{Height: 1, Hash: lane.AnchorHash, Time: time.Date(2026, 5, 2, 1, 0, 0, 0, time.UTC),
		Header: json.RawMessage(`{"chain_id":"fixture"}`), Results: results,
		Transactions: []comet.Transaction{{Raw: raw}, {Raw: govBytes(1, contract("alice", "registry")), Code: 5}}})
	if err := db.WriteBlocks(ctx, id, []store.Block{b}); err != nil {
		t.Fatal(err)
	}
	r, s, err := New(db.Pool(), id)
	if err != nil {
		t.Fatal(err)
	}
	type decodedPage struct {
		Items []*archiveAction
		Next  string
	}
	run := func(q string) decodedPage {
		t.Helper()
		resp := s.Exec(ctx, `{ page: `+q+` }`, "", nil)
		if len(resp.Errors) > 0 {
			t.Fatal(resp.Errors)
		}
		var out struct{ Page decodedPage }
		if err := json.Unmarshal(resp.Data, &out); err != nil {
			t.Fatal(err)
		}
		return out.Page
	}
	p := run(`proposals(success:true) { next items { proposalId sender title summary metadata expedited messageTypes body decoded } }`)
	if len(p.Items) != 2 || p.Next != "" || *p.Items[0].ProposalID != "42" || *p.Items[0].Title != "Old" || *p.Items[0].Summary != "Details" || *p.Items[1].ProposalID != "18446744073709551615" || *p.Items[1].Sender != "alice" || *p.Items[1].Metadata != "ref" || !*p.Items[1].Expedited || !p.Items[1].Decoded || !strings.Contains(*p.Items[1].Body, "@type") || p.Items[1].MessageTypes[0] != "/cosmos.bank.v1beta1.MsgSend" {
		t.Fatal("proposal mismatch", p)
	}
	v := run(`votes(proposalId:"42",voter:"alice",success:true,limit:1) { next items { voter typeUrl txHash txIndex messageIndex option weighted options { option weight } metadata } }`)
	if len(v.Items) != 1 || v.Next != "1:0:4" || !v.Items[0].Weighted || v.Items[0].Option != nil || *v.Items[0].Metadata != "revision" || v.Items[0].TxHash != fmt.Sprintf("%X", sha256.Sum256(raw)) || len(v.Items[0].Options) != 2 || v.Items[0].Options[1] != (weightedVote{2, "0.75"}) {
		t.Fatal("weighted vote mismatch", v)
	}
	v = run(`votes(proposalId:"42",sender:"alice",success:true,limit:1,before:"1:0:4") { next items { proposalId voter option weighted } }`)
	if len(v.Items) != 1 || v.Next != "" || *v.Items[0].Option != 1 || *v.Items[0].ProposalID != "42" || v.Items[0].Weighted {
		t.Fatal("vote page mismatch", v)
	}
	for _, q := range []string{`votes(voter:"bob",proposalId:"42")`, `contractExecutions(contract:"registry",sender:"alice",success:true)`, `proposals(sender:"alice",proposalId:"42")`, `proposals(minHeight:2)`} {
		if p := run(q + ` {next items {height}}`); len(p.Items) > 0 {
			t.Fatal("incorrect match", q, p)
		}
	}
	e := run(`contractExecutions(contract:"registry",sender:"alice",success:false) {next items {messageIndex code success contract sender body msg decoded}}`)
	if len(e.Items) != 1 || e.Items[0].Code != "5" || e.Items[0].Success || !e.Items[0].Decoded || !strings.Contains(*e.Items[0].Msg, "update") {
		t.Fatal("execution mismatch", e)
	}
	// A sparse filter must progress past type-only rows without cutting off
	// matching history. A full scan chunk contains no matching messages.
	many := make([][]byte, 201)
	for i := range many {
		voter := "other"
		if i == 0 {
			voter = "target"
		}
		many[i] = govAny(gov+"MsgVoteWeighted", govNum(1, 42), govText(2, voter), govBytes(3, govNum(1, 1), govText(2, "1")))
	}
	newer := ingest.ProjectBlock(comet.Block{Height: 2, ParentHash: lane.AnchorHash, Hash: strings.Repeat("b", 64),
		Time: b.Time.Add(time.Second), Header: b.Header, Results: json.RawMessage(`{"txs_results":[{"code":0}]}`),
		Transactions: []comet.Transaction{{Raw: govBytes(1, many...)}}})
	if err := db.WriteBlocks(ctx, id, []store.Block{newer}); err != nil {
		t.Fatal(err)
	}
	empty := run(`votes(minHeight:2,voter:"target") {next items {height}}`)
	if len(empty.Items) != 0 || empty.Next != "2:0:1" {
		t.Fatal("missing sparse continuation", empty)
	}
	last := run(`votes(minHeight:2,voter:"target",before:"2:0:1") {next items {messageIndex}}`)
	if len(last.Items) != 1 || last.Items[0].MessageIndex != 0 || last.Next != "" {
		t.Fatal("incorrect continuation", last)
	}
	lane.Incarnation++
	other, err := db.EnsureLane(ctx, lane)
	if err != nil {
		t.Fatal(err)
	}
	r.id = other
	if p := run(`proposals {next items {height}}`); len(p.Items) > 0 {
		t.Fatal("cross-incarnation leak")
	}
}
