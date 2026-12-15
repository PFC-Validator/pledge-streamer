package gqlapi

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/PFC-Validator/pledge-streamer/comet"
	"github.com/PFC-Validator/pledge-streamer/internal/ingest"
	"github.com/PFC-Validator/pledge-streamer/internal/store"
)

func TestHistoryBounds(t *testing.T) {
	s, err := Historical(nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`messageHistory(minHeight:2,maxHeight:1)`, `messageHistory(minHeight:1,maxHeight:2,before:"1:-1:0")`,
		`messageHistory(minHeight:1,maxHeight:2,proposalId:"00")`,
		`contractEventHistory(contract:"",minHeight:1,maxHeight:2)`,
		`contractEventHistory(contract:"a",minHeight:1,maxHeight:2,before:"3:0:0")`,
		`stateCoverage(minHeight:1,maxHeight:2,before:"~")`,
		`stateChanges(profile:"a",store:"b",key:"bad",minHeight:1,maxHeight:2)`,
	} {
		if v := s.Exec(t.Context(), "{"+q+"{next}}", "", nil); len(v.Errors) == 0 {
			t.Fatal(q)
		}
	}
}

func TestHistoryIndexes(t *testing.T) {
	db, id, lane := fixtureDB(t)
	ctx := t.Context()
	s, err := Historical(db.Pool(), id)
	if err != nil {
		t.Fatal(err)
	}
	check := func(q, want string) {
		t.Helper()
		v := s.Exec(ctx, "{"+q+"}", "", nil)
		if len(v.Errors) > 0 {
			t.Fatalf("%s: %v", q, v.Errors)
		}
		var a, b any
		if json.Unmarshal(v.Data, &a) != nil || json.Unmarshal([]byte(want), &b) != nil || !reflect.DeepEqual(a, b) {
			t.Fatalf("%s\nactual %s\nwant %s", q, v.Data, want)
		}
	}
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Pool().Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	const authz = "/cosmos.authz.v1beta1.MsgExec"
	const vote = "/cosmos.gov.v1.MsgVote"
	inner := govAny(vote, govNum(1, 4853), govText(2, "voter"), govNum(3, 1))
	// govAny returns TxBody's field 1. Repack using the raw Any, irrespective of its length.
	wrap := func(g string, child []byte) []byte {
		return govAny(authz, govText(1, g), govBytes(2, govFields(child).last(1)))
	}
	top := govAny(vote, govNum(1, 4853), govText(2, "direct"), govNum(3, 2))
	raw := govBytes(1, top, wrap("outer", wrap("inner", inner)))
	const attr = `{"key":"_contract_address","value":"hub"}`
	e := `{"type":"wasm","attributes":[` + attr + `,{"key":"action","value":"claim_rewards"},{"key":"action","value":"deposit"},{"key":"to","value":"pool"}]}`
	other := `{"type":"wasm","attributes":[` + attr + `,{"key":"to","value":"other"}]}`
	results := `{"txs_results":[{"code":0,"events":[` + e + "," + other + `]},{"code":5,"events":[` + e + `]}],"finalize_block_events":[` + other + `]}`
	b := ingest.ProjectBlock(comet.Block{Height: 1, Time: time.Date(2026, 1, 31, 23, 59, 59, 0, time.UTC), Hash: lane.AnchorHash, Header: json.RawMessage(`{"chain_id":"fixture"}`), Results: []byte(results), Transactions: []comet.Transaction{{Raw: raw}, {Raw: raw, Code: 5}}})
	if err := db.WriteBlocks(ctx, id, []store.Block{b}); err != nil {
		t.Fatal(err)
	}
	run := func() {
		check(`votes(proposalId:"4853",success:true){items{voter}}`, `{"votes":{"items":[{"voter":"direct"}]}}`)
		check(`messageHistory(minHeight:1,maxHeight:1,proposalId:"4853",success:true,limit:1){complete items{path grantees sender ordinal} next}`, `{"messageHistory":{"complete":true,"items":[{"path":[1,0,0],"grantees":["outer","inner"],"sender":"voter","ordinal":3}],"next":"1:0:3"}}`)
		check(`messageHistory(minHeight:1,maxHeight:1,proposalId:"4853",success:true,before:"1:0:3"){items{path grantees sender} next}`, `{"messageHistory":{"items":[{"path":[0],"grantees":[],"sender":"direct"}],"next":""}}`)
		check(`messageHistory(minHeight:1,maxHeight:2,grantee:"outer",proposalId:"4853",success:false,nested:true){complete items{path success}}`, `{"messageHistory":{"complete":false,"items":[{"path":[1,0,0],"success":false}]}}`)
		check(`contractEventHistory(minHeight:1,maxHeight:1,contract:"hub",attributes:[{key:"action",value:"claim_rewards"},{key:"action",value:"deposit"},{key:"to",value:"pool"}]){complete items{eventIndex attributes{value}}}`, `{"contractEventHistory":{"complete":true,"items":[{"eventIndex":0,"attributes":[{"value":"hub"},{"value":"claim_rewards"},{"value":"deposit"},{"value":"pool"}]}]}}`)
		check(`contractEventHistory(minHeight:1,maxHeight:1,contract:"hub",attributes:[{key:"action",value:"deposit"},{key:"to",value:"other"}]){items{height}}`, `{"contractEventHistory":{"items":[]}}`)
		check(`contractEventHistory(minHeight:1,maxHeight:1,contract:"hub",limit:2){items{txIndex eventIndex} next}`, `{"contractEventHistory":{"items":[{"txIndex":0,"eventIndex":1},{"txIndex":0,"eventIndex":0}],"next":"1:0:0"}}`)
		check(`contractEventHistory(minHeight:1,maxHeight:1,contract:"hub",before:"1:0:0"){items{txIndex txHash} next}`, `{"contractEventHistory":{"items":[{"txIndex":-1,"txHash":""}],"next":""}}`)
	}
	run()
	exec("DELETE FROM contract_events;DELETE FROM message_paths;UPDATE blocks SET history_indexed=false")
	check(`contractEventHistory(minHeight:1,maxHeight:1,contract:"hub"){complete items{height}}`, `{"contractEventHistory":{"complete":false,"items":[]}}`)
	for _, want := range []int{1, 0} {
		if n, err := db.IndexHistory(ctx, id, 1); err != nil || n != want {
			t.Fatal(n, err)
		}
	}
	run()
	for h := 2; h <= 5; h++ {
		prev := b.Hash
		b = store.Block{Height: int64(h), Time: b.Time.Add(time.Second), Hash: fmt.Sprintf("%064x", h), ParentHash: prev, Header: b.Header, Results: []byte("{}")}
		if err := db.WriteBlocks(ctx, id, []store.Block{b}); err != nil {
			t.Fatal(err)
		}
	}
	capture := func(h int, changes string) {
		exec(`INSERT INTO readnode_changes SELECT incarnation_id,height,block_hash,'bank-v1',$2 FROM blocks WHERE height=$1`, h, changes)
	}
	capture(1, `[{"store":"bank","key":"AQ==","value":"AA==","delete":false},{"store":"bank","key":"AQ==","value":"Ag==","delete":false}]`)
	capture(2, "[]")
	capture(4, "[]")
	capture(5, `[{"store":"bank","key":"AQ==","value":null,"delete":true}]`)
	exec(`INSERT INTO readnode_changes SELECT incarnation_id,height,decode(repeat('ff',32),'hex'),'bank-v1','[]' FROM blocks WHERE height=3`)
	for h, status := range []string{"PRESENT", "PRESENT", "CAPTURE_GAP", "CAPTURE_GAP", "DELETED", "MISSING_BLOCK"} {
		value := "null"
		if h < 2 {
			value = `"Ag=="`
		}
		check(fmt.Sprintf(`stateAt(profile:"bank-v1",store:"bank",key:"AQ==",height:%d){status value}`, h+1), fmt.Sprintf(`{"stateAt":{"status":"%s","value":%s}}`, status, value))
	}
	check(`stateAt(profile:"bank-v1",store:"bank",key:"Aw==",height:2){status value}`, `{"stateAt":{"status":"UNKNOWN","value":null}}`)
	check(`stateCoverage(minHeight:1,maxHeight:5){items{startHeight endHeight}}`, `{"stateCoverage":{"items":[{"startHeight":4,"endHeight":5},{"startHeight":1,"endHeight":2}]}}`)
	check(`stateChanges(profile:"bank-v1",store:"bank",key:"AQ==",minHeight:1,maxHeight:5,limit:2){complete items{index deleted} next}`, `{"stateChanges":{"complete":false,"items":[{"index":0,"deleted":true},{"index":1,"deleted":false}],"next":"1:0:1"}}`)
	check(`stateChanges(profile:"bank-v1",store:"bank",minHeight:1,maxHeight:2,before:"1:0:1"){complete items{index value} next}`, `{"stateChanges":{"complete":true,"items":[{"index":0,"value":"AA=="}],"next":""}}`)
	if err := db.Maintain(ctx, time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), 1); err != nil {
		t.Fatal(err)
	}
	check(`stateAt(profile:"bank-v1",store:"bank",key:"AQ==",height:2){status}`, `{"stateAt":{"status":"UNKNOWN"}}`)
	if strings.Contains(string(s.Exec(ctx, `{messageHistory(minHeight:1,maxHeight:1){items{sender}}}`, "", nil).Data), "voter") {
		t.Fatal("retained expired message")
	}
}

func TestHistoricalStateBaseline(t *testing.T) {
	db, id, lane := fixtureDB(t)
	ctx := t.Context()
	s, err := Historical(db.Pool(), id)
	if err != nil {
		t.Fatal(err)
	}
	root := bytes.Repeat([]byte{7}, 32)
	var hashes [][]byte
	prev := ""
	for h := 1; h <= 4; h++ {
		hash := fmt.Sprintf("%064x", h)
		if h == 1 {
			hash = lane.AnchorHash
		}
		raw, _ := hex.DecodeString(hash)
		hashes = append(hashes, raw)
		b := store.Block{Height: int64(h), Time: time.Date(2026, 5, 1, 0, 0, h, 0, time.UTC), Hash: hash, ParentHash: prev, Header: []byte(`{"chain_id":"fixture"}`), Results: []byte(fmt.Sprintf(`{"app_hash":"%X"}`, root))}
		if err := db.WriteBlocks(ctx, id, []store.Block{b}); err != nil {
			t.Fatal(err)
		}
		prev = hash
	}
	key := store.StateRecord{Store: "bank", Key: []byte{1}, Value: []byte{5}}
	write := func(h int, baseline bool, records ...store.StateRecord) error {
		if records == nil {
			records = []store.StateRecord{}
		}
		return db.WriteState(ctx, id, int64(h), hashes[h-1], root, "p", records, baseline)
	}
	if err := db.WriteState(ctx, id, 1, hashes[0], hashes[1], "p", []store.StateRecord{key}, true); !errors.Is(err, store.ErrConflict) {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := write(1, true, key); err != nil {
			t.Fatal(err)
		}
		if err := write(2, false); err != nil {
			t.Fatal(err)
		}
	}
	other := key
	other.Key = []byte{3}
	conflict := key
	conflict.Value = []byte{6}
	if err := write(1, true, other, conflict); !errors.Is(err, store.ErrConflict) {
		t.Fatal(err)
	}
	if err := write(2, false, key); !errors.Is(err, store.ErrConflict) {
		t.Fatal(err)
	}
	if err := write(4, false, store.StateRecord{Store: "bank", Key: key.Key, Delete: true}); err != nil {
		t.Fatal(err)
	}
	check := func(height int, status, value string) {
		t.Helper()
		q := fmt.Sprintf(`{stateAt(profile:"p",store:"bank",key:"AQ==",height:%d){status value}}`, height)
		r := s.Exec(ctx, q, "", nil)
		if len(r.Errors) > 0 || string(r.Data) != fmt.Sprintf(`{"stateAt":{"status":"%s","value":%s}}`, status, value) {
			t.Fatal(q, string(r.Data), r.Errors)
		}
	}
	check(1, "PRESENT", `"BQ=="`)
	check(2, "PRESENT", `"BQ=="`)
	check(3, "CAPTURE_GAP", "null")
	check(4, "DELETED", "null")
	if err := write(3, false, conflict); err != nil {
		t.Fatal(err)
	}
	check(3, "PRESENT", `"Bg=="`)
	var n int
	if err := db.Pool().QueryRow(ctx, "SELECT count(*) FROM state_baselines").Scan(&n); err != nil || n != 1 {
		t.Fatal(n, err)
	}
}
