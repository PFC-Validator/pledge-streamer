package archive

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

type transferRow struct {
	Height    int64     `json:"height"`
	Tx        int       `json:"tx_index"`
	Index     int       `json:"transfer_index"`
	Event     int       `json:"event_index"`
	Time      time.Time `json:"block_time"`
	Hash      string    `json:"hash"`
	Sender    string    `json:"sender"`
	Recipient string    `json:"recipient"`
	Denom     string    `json:"denom"`
	Amount    string    `json:"amount"`
	Direction string    `json:"direction"`
}

func transferFilters(w http.ResponseWriter, r *http.Request, id int64, totals bool) *filters {
	keys := []string{"address", "direction", "counterparty", "denom", "from", "until", "min_height", "max_height", "limit"}
	if totals {
		keys = append(keys, "group_by", "after")
	} else {
		keys = append(keys, "before", "height")
	}
	f := readFilters(w, r, id, "x", keys...)
	if f == nil {
		return nil
	}
	f.window("x")
	if !f.values.Has("address") {
		bad(w, "address is required")
		return nil
	}
	address := f.bind(f.values.Get("address"))
	switch f.values.Get("direction") {
	case "in":
		f.add("x.recipient=" + address + " AND x.sender<>" + address)
	case "out":
		f.add("x.sender=" + address + " AND x.recipient<>" + address)
	case "self":
		f.add("x.sender=" + address + " AND x.recipient=" + address)
	case "":
		if totals {
			bad(w, "totals require direction=in, out or self")
			return nil
		}
		f.add("(x.sender=" + address + " OR x.recipient=" + address + ")")
	default:
		bad(w, "direction must be in, out or self")
		return nil
	}
	if v := f.values.Get("counterparty"); v != "" {
		f.add("(CASE WHEN x.sender=" + address + " THEN x.recipient ELSE x.sender END)=" + f.bind(v))
	}
	if v := f.values.Get("denom"); v != "" {
		f.add("x.denom=" + f.bind(v))
	}
	return f
}

func (a archiveAPI) transfers(w http.ResponseWriter, r *http.Request, id int64) {
	f := transferFilters(w, r, id, false)
	if f == nil || !f.cursor(w, "x.height", "x.tx_index", "x.transfer_index") {
		return
	}
	sql := `SELECT x.height,x.tx_index,x.transfer_index,x.event_index,b.block_time,upper(encode(t.tx_hash,'hex')),
    x.sender,x.recipient,x.denom,x.amount::text,
    CASE WHEN x.sender=x.recipient THEN 'self' WHEN x.sender=` + f.bind(f.values.Get("address")) + ` THEN 'out' ELSE 'in' END
    FROM transfers x JOIN blocks b USING(incarnation_id,block_month,height)
    JOIN transactions t USING(incarnation_id,block_month,height,tx_index)` + f.clause() +
		" ORDER BY x.height DESC,x.tx_index DESC,x.transfer_index DESC"
	page(a, w, r, f, "transfers", sql, func(v transferRow) string { return fmt.Sprintf("%d:%d:%d", v.Height, v.Tx, v.Index) })
}

// Count only a bounded input before grouping. An overflow produces a single
// sentinel with a negative count, never a partial financial result.
const aggregateInputLimit = 50000

func aggregateInput(source string) string {
	return fmt.Sprintf(`WITH input AS MATERIALIZED (%s LIMIT %d),
 stats AS (SELECT count(*) > %d AS exceeded FROM input) `, source, aggregateInputLimit+1, aggregateInputLimit)
}

type totalRow struct {
	Group        string    `json:"group"`
	Denom        string    `json:"denom"`
	Amount       string    `json:"amount"`
	Transfers    int64     `json:"transfer_count"`
	Transactions int64     `json:"tx_count"`
	First        time.Time `json:"first_time"`
	Last         time.Time `json:"last_time"`
}

func (a archiveAPI) totals(w http.ResponseWriter, r *http.Request, id int64) {
	f := transferFilters(w, r, id, true)
	if f == nil {
		return
	}
	group := "to_char(x.block_month,'YYYY-MM')"
	switch f.values.Get("group_by") {
	case "counterparty":
		group = "x.recipient"
		if f.values.Get("direction") == "in" {
			group = "x.sender"
		}
	case "", "month":
	default:
		bad(w, "group_by must be month or counterparty")
		return
	}
	if v := f.values.Get("after"); v != "" {
		data, err := base64.RawURLEncoding.DecodeString(v)
		var parts []string
		if err != nil || !utf8.Valid(data) || json.Unmarshal(data, &parts) != nil || len(parts) != 2 || strings.ContainsRune(parts[0]+parts[1], 0) {
			bad(w, "invalid after cursor")
			return
		}
		f.add("(" + group + ",x.denom)>(" + f.bind(parts[0]) + "," + f.bind(parts[1]) + ")")
	}
	source := "SELECT " + group + ` AS bucket,x.denom,x.amount,x.height,x.tx_index,b.block_time
 FROM transfers x JOIN blocks b USING(incarnation_id,block_month,height)` + f.clause()
	sql := aggregateInput(source) + `
 SELECT bucket,denom,sum(amount)::text,count(*),count(DISTINCT (height,tx_index)),
 min(block_time),max(block_time) FROM input WHERE NOT (SELECT exceeded FROM stats)
 GROUP BY 1,2
 UNION ALL SELECT '','','',-1,0,now(),now() FROM stats WHERE exceeded
 ORDER BY 1,2`
	page(a, w, r, f, "totals", sql, func(v totalRow) string {
		data, _ := json.Marshal([]string{v.Group, v.Denom})
		return base64.RawURLEncoding.EncodeToString(data)
	})
}

type cohort struct {
	Month   string `json:"month"`
	Senders int64  `json:"senders"`
}

// A later reporting window must not turn repeat senders into new senders.
// Compute the first retained observation before filtering on the lower bound.
func (a archiveAPI) cohorts(w http.ResponseWriter, r *http.Request, id int64) {
	f := readFilters(w, r, id, "m", "contract", "from", "until", "max_height", "sender_kind")
	if f == nil {
		return
	}
	contract := f.values.Get("contract")
	if contract == "" {
		bad(w, "contract is required")
		return
	}
	f.add("m.contract_address=" + f.bind(contract))
	f.add("m.type_url='/cosmwasm.wasm.v1.MsgExecuteContract' AND m.sender IS NOT NULL AND t.result_code=0")
	switch f.values.Get("sender_kind") {
	case "terra20":
		f.add("m.sender ~ '^terra1[023456789acdefghjklmnpqrstuvwxyz]{38}$'")
	case "":
	default:
		bad(w, "sender_kind must be terra20 or omitted")
		return
	}
	if !f.until.IsZero() {
		f.add("b.block_time < " + f.bind(f.until))
	}
	source := `SELECT m.sender,b.block_time
    FROM messages m JOIN transactions t USING(incarnation_id,block_month,height,tx_index)
    JOIN blocks b USING(incarnation_id,block_month,height)` + f.clause()
	sql := aggregateInput(source) + `, first_calls AS (
 SELECT sender,min(block_time) AS seen FROM input WHERE NOT (SELECT exceeded FROM stats) GROUP BY sender)
    SELECT to_char(seen AT TIME ZONE 'UTC','YYYY-MM'),count(*) FROM first_calls`
	if !f.from.IsZero() {
		sql += " WHERE seen >= " + f.bind(f.from)
	}
	rows, err := a.db.Query(r.Context(), sql+" GROUP BY 1 UNION ALL SELECT '',-1 FROM stats WHERE exceeded ORDER BY 1", f.args...)
	if err != nil {
		readError(w, r, err)
		return
	}
	list, err := pgx.CollectRows(rows, pgx.RowToStructByPos[cohort])
	if err != nil {
		readError(w, r, err)
		return
	}
	var count int64
	for _, c := range list {
		if c.Senders < 0 {
			reportOverflow(w)
			return
		}
		count += c.Senders
	}
	respond(w, 200, map[string]any{"contract": contract, "scope": "first_successful_direct_execution_in_retained_history", "unique_senders": count, "cohorts": list})
}

func reportOverflow(w http.ResponseWriter) {
	respond(w, http.StatusUnprocessableEntity, map[string]string{"error": "report exceeds input limit; narrow the query or use offline reporting"})
}
