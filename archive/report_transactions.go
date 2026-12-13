package archive

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// Only the two expanded searches used by the explorer are accepted. The basic
// transaction listing keeps its original filter and response contract.
func (a archiveAPI) listReportTransactions(w http.ResponseWriter, r *http.Request) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || q.Get("expand") != "messages" || q.Get("status") != "success" {
		badRequest(w)
		return
	}
	for _, values := range q {
		if len(values) != 1 || values[0] == "" {
			badRequest(w)
			return
		}
	}
	proposal, contract, role := q.Get("proposal_id"), q.Get("contract"), q.Get("role")
	switch {
	case proposal != "" && contract == "" && role == "":
		n, err := strconv.ParseUint(proposal, 10, 64)
		if err != nil || n == 0 || strconv.FormatUint(n, 10) != proposal {
			badRequest(w)
			return
		}
	case proposal == "" && addressPattern.MatchString(contract) && role == "sender" && q.Has("address"):
	default:
		badRequest(w)
		return
	}
	for _, key := range []string{"expand", "status", "proposal_id", "contract", "role"} {
		q.Del(key)
	}
	f, ok := parseFilters(q.Encode())
	if !ok || f.height != nil {
		badRequest(w)
		return
	}
	a.withLane(func(w http.ResponseWriter, r *http.Request, id int64) {
		a.reportTransactions(w, r, id, f, proposal, contract)
	})(w, r)
}

func (a archiveAPI) reportTransactions(w http.ResponseWriter, r *http.Request, id int64, f txFilters, proposal, contract string) {
	predicate := "m.type_url IN ('/cosmos.gov.v1.MsgVote','/cosmos.gov.v1beta1.MsgVote') AND m.body->>'proposal_id'=$2"
	target := proposal
	if contract != "" {
		predicate = "m.type_url='/cosmwasm.wasm.v1.MsgExecuteContract' AND m.contract_address=$2"
		target = contract
	}
	// A sender and a contract (or proposal) must occur in the same message.
	query := `WITH matches AS (
 SELECT DISTINCT m.incarnation_id,m.block_month,m.height,m.tx_index
 FROM messages m JOIN transactions t USING(incarnation_id,block_month,height,tx_index)
 WHERE m.incarnation_id=$1 AND ` + predicate + ` AND t.result_code=0
 AND ($3::text='' OR m.sender=$3)
 AND ($4::bigint IS NULL OR (m.height,m.tx_index)<($4,$5::integer))
 ORDER BY m.height DESC,m.tx_index DESC LIMIT $6)
 SELECT upper(encode(t.tx_hash,'hex')), b.block_time, t.height, t.tx_index,
 (SELECT jsonb_agg(m.body ORDER BY m.message_index) FROM messages m
 WHERE (m.incarnation_id,m.block_month,m.height,m.tx_index)=(t.incarnation_id,t.block_month,t.height,t.tx_index))
 FROM matches JOIN transactions t USING(incarnation_id,block_month,height,tx_index)
 JOIN blocks b USING(incarnation_id,block_month,height)
 ORDER BY t.height DESC,t.tx_index DESC`
	rows, err := a.db.Query(r.Context(), query, id, target, f.address, f.beforeHeight, f.beforeIndex, f.limit+1)
	if err != nil {
		readError(w, r, err)
		return
	}
	defer rows.Close()
	type submission struct {
		Hash     string          `json:"hash"`
		Time     time.Time       `json:"block_time"`
		Height   int64           `json:"height"`
		Index    int32           `json:"tx_index"`
		Messages json.RawMessage `json:"messages"`
	}
	list := make([]submission, 0, f.limit)
	next := ""
	for rows.Next() {
		var row submission
		if err := rows.Scan(&row.Hash, &row.Time, &row.Height, &row.Index, &row.Messages); err != nil {
			readError(w, r, err)
			return
		}
		if len(list) == f.limit {
			last := list[len(list)-1]
			next = fmt.Sprintf("%d:%d", last.Height, last.Index)
			break
		}
		list = append(list, row)
	}
	if err := rows.Err(); err != nil {
		readError(w, r, err)
		return
	}
	respond(w, 200, map[string]any{"transactions": list, "next": next})
}
