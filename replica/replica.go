// Package replica serves read-only, replayable views of a single Pledge archive.
package replica

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Handler serves trusted local consumers. State includes raw values, so never
// expose this handler publicly or share it across untrusted tenants.
func Handler(pool *pgxpool.Pool, incarnationID int64) http.Handler {
	s := service{pool, incarnationID}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /coverage", s.serve)
	mux.HandleFunc("GET /entries", s.serve)
	mux.HandleFunc("GET /subscribe", s.serve)
	return mux
}

type service struct {
	pool *pgxpool.Pool
	id   int64
}

type scope struct {
	Schema       int    `json:"schema"`
	Lane         string `json:"lane"`
	Chain        string `json:"chain_id"`
	Incarnation  int    `json:"incarnation"`
	AnchorHeight int64  `json:"anchor_height"`
	Anchor       string `json:"anchor_hash"`
	Topic        string `json:"topic,omitempty"`
	Profile      string `json:"profile,omitempty"`
}

type cursor struct {
	scope
	Height int64  `json:"height"`
	Hash   string `json:"block_hash"`
	Digest string `json:"digest"`
}

func (c cursor) encode() string {
	data, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(data)
}

type query struct {
	topic, profile string
	from, limit    int64
	after          *cursor
}

var invalid = errors.New("invalid parameters or cursor")
var conflict = errors.New("cursor scope or source mismatch")
var tooLarge = errors.New("block exceeds replica page size")

func parse(v url.Values) (query, error) {
	q := query{topic: v.Get("topic"), profile: v.Get("profile"), limit: 8}
	for k, vs := range v {
		if len(vs) != 1 || vs[0] == "" {
			return q, invalid
		}
		switch k {
		case "topic", "profile", "from_height", "after", "limit":
		default:
			return q, invalid
		}
	}
	needsProfile := q.topic == "state"
	if _, ok := views[q.topic]; !ok || needsProfile != (q.profile != "") || len(q.profile) > 256 {
		return q, invalid
	}
	if v.Has("limit") {
		n, err := strconv.ParseInt(v.Get("limit"), 10, 64)
		if err != nil || n < 1 || n > 64 {
			return q, invalid
		}
		q.limit = n
	}
	if v.Has("from_height") {
		n, err := strconv.ParseInt(v.Get("from_height"), 10, 64)
		if err != nil || n < 1 || n == math.MaxInt64 {
			return q, invalid
		}
		q.from = n
	}
	if raw := v.Get("after"); raw != "" {
		if len(raw) > 4096 || q.from != 0 {
			return q, invalid
		}
		b, err := base64.RawURLEncoding.DecodeString(raw)
		var c cursor
		if err != nil || json.Unmarshal(b, &c) != nil || c.Schema != 1 || c.Height < 1 || c.Height >= math.MaxInt64-1 || len(c.Hash) != 64 || len(c.Digest) != 64 || c.encode() != raw {
			return q, invalid
		}
		q.after = &c
		q.from = c.Height + 1
	}
	return q, nil
}

type interval struct {
	Start int64 `json:"start_height"`
	End   int64 `json:"end_height"`
}

type entry struct {
	Height int64           `json:"height"`
	Hash   string          `json:"block_hash"`
	Digest string          `json:"digest"`
	Items  json.RawMessage `json:"items"`
}

type page struct {
	scope
	Earliest int64 `json:"earliest_height"`
	Tip      int64 `json:"archive_tip"`
	Lag      int64 `json:"lag_blocks"`

	Ranges  []interval `json:"archive_ranges,omitempty"`
	More    bool       `json:"more_ranges,omitempty"`
	Entries []entry    `json:"entries,omitempty"`
	Gap     *interval  `json:"gap,omitempty"`
	After   string     `json:"after,omitempty"`
}

// A cursor covers the entire height, even when a view contains zero rows.
// Restrict joined rows to the same partition and preserve source ordering.
var views = map[string]string{
	"transfers": `(SELECT COALESCE(jsonb_agg(jsonb_build_object(
		'tx_index',t.tx_index,'transfer_index',t.transfer_index,'event_index',t.event_index,
		'sender',t.sender,'recipient',t.recipient,'denom',t.denom,'amount',t.amount::text)
		ORDER BY t.tx_index,t.transfer_index),'[]'::jsonb)
		FROM transfers t WHERE t.incarnation_id=b.incarnation_id AND t.block_month=b.block_month AND t.height=b.height)`,
	"contracts": `(SELECT COALESCE(jsonb_agg(jsonb_build_object(
		'tx_index',m.tx_index,'message_index',m.message_index,'contract',m.contract_address,
		'sender',m.sender,'type_url',m.type_url,'body',m.body,'result_code',t.result_code)
		ORDER BY m.tx_index,m.message_index),'[]'::jsonb)
		FROM messages m JOIN transactions t USING(incarnation_id,block_month,height,tx_index)
		WHERE m.incarnation_id=b.incarnation_id AND m.block_month=b.block_month
		AND m.height=b.height AND m.contract_address IS NOT NULL)`,
	"state": `(SELECT changes FROM readnode_changes c WHERE c.incarnation_id=b.incarnation_id
		AND c.height=b.height AND c.block_hash=b.block_hash AND c.profile=$4)`,
}

func (s service) read(ctx context.Context, q query, coverage bool) (page, error) {
	var p page
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return p, err
	}
	defer tx.Rollback(ctx)
	p.Schema, p.Topic, p.Profile = 1, q.topic, q.profile
	err = tx.QueryRow(ctx, `SELECT slug,chain_id,incarnation,anchor_height,encode(anchor_hash,'hex'),
		COALESCE(min(start_height),0),COALESCE(max(end_height),0)
		FROM lane_details CROSS JOIN incarnations i LEFT JOIN coverage_ranges r ON r.incarnation_id=i.id
		WHERE i.id=$1 GROUP BY slug,i.id`, s.id).Scan(&p.Lane, &p.Chain, &p.Incarnation, &p.AnchorHeight, &p.Anchor, &p.Earliest, &p.Tip)
	if err != nil {
		return p, err
	}
	if coverage {
		p.Topic = ""
		rows, err := tx.Query(ctx, `SELECT start_height,end_height FROM coverage_ranges
			WHERE incarnation_id=$1 AND end_height>=$2 ORDER BY start_height LIMIT $3`, s.id, q.from, q.limit+1)
		if err != nil {
			return p, err
		}
		p.Ranges, err = pgx.CollectRows(rows, pgx.RowToStructByPos[interval])
		if int64(len(p.Ranges)) > q.limit {
			p.More = true
			p.Ranges = p.Ranges[:q.limit]
		}
		return p, err
	}
	if q.after != nil {
		if p.scope != q.after.scope || q.after.Height > p.Tip {
			return p, conflict
		}
		p.After = q.after.encode()
	}
	if p.Tip == 0 || q.from == 0 && p.Earliest > p.Tip {
		return p, nil
	}
	next := q.from
	if next == 0 {
		next = p.Earliest
	}
	if next > p.Tip+1 {
		return p, invalid
	}
	p.Lag = p.Tip - next + 1
	first := next
	if q.after != nil && q.after.Height >= p.Earliest {
		first--
	}
	last := min(p.Tip, next+min(q.limit-1, math.MaxInt64-next))
	if next < p.Earliest {
		p.Gap = &interval{next, min(p.Earliest-1, next+min(q.limit-1, math.MaxInt64-next))}
		return p, nil
	}
	if first > last {
		return p, nil
	}
	args := []any{s.id, first, last}
	if q.profile != "" {
		args = append(args, q.profile)
	}
	rows, err := tx.Query(ctx, `SELECT b.height,encode(b.block_hash,'hex'),COALESCE(encode(b.parent_hash,'hex'),''),`+views[q.topic]+`
		FROM blocks b WHERE b.incarnation_id=$1 AND b.height BETWEEN $2 AND $3 ORDER BY b.height`, args...)
	if err != nil {
		return p, err
	}
	defer rows.Close()
	var previous string
	if q.after != nil {
		previous = q.after.Hash
	}
	const budget = 16 << 20
	total := 0
	expect := first
	for rows.Next() {
		var e entry
		var parent string
		if err = rows.Scan(&e.Height, &e.Hash, &parent, &e.Items); err != nil {
			return p, err
		}
		if e.Height != expect {
			p.Gap = &interval{expect, e.Height - 1}
			break
		}
		if len(e.Items) == 0 || e.Items[0] != '[' {
			p.Gap = &interval{e.Height, e.Height}
			break
		}
		e.Items, err = json.Marshal(e.Items)
		if err != nil {
			return p, err
		}
		hash := sha256.Sum256(e.Items)
		e.Digest = hex.EncodeToString(hash[:])
		c := cursor{p.scope, e.Height, e.Hash, e.Digest}
		expect++
		if e.Height < next {
			if *q.after != c {
				return p, conflict
			}
			continue
		}
		if previous != "" && parent != previous {
			return p, conflict
		}
		total += len(e.Items)
		if total > budget {
			if len(p.Entries) == 0 {
				return p, tooLarge
			}
			break
		}
		previous = e.Hash
		p.Entries = append(p.Entries, e)
		p.After = c.encode()
		p.Lag = p.Tip - e.Height
	}
	if err = rows.Err(); err != nil {
		return p, err
	}
	if p.Gap == nil && total <= budget && expect <= last {
		p.Gap = &interval{expect, last}
	}
	return p, nil
}

func (s service) serve(w http.ResponseWriter, r *http.Request) {
	stream, coverage := r.URL.Path == "/subscribe", r.URL.Path == "/coverage"
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	v, err := url.ParseQuery(r.URL.RawQuery)
	if coverage {
		if v.Has("after") || v.Has("topic") || v.Has("profile") {
			err = invalid
		}
		v.Set("topic", "transfers")
	}
	q, parseErr := parse(v)
	if err != nil || parseErr != nil || r.Method != "GET" {
		w.WriteHeader(400)
		json.NewEncoder(w).Encode(map[string]string{"error": invalid.Error()})
		return
	}
	if stream {
		w.Header().Set("Content-Type", "application/x-ndjson")
	}
	controller := http.NewResponseController(w)
	enc := json.NewEncoder(w)
	started := false
	for {
		p, err := s.read(r.Context(), q, coverage)
		_ = controller.SetWriteDeadline(time.Now().Add(10 * time.Second))
		if err != nil {
			status, msg := 503, "archive unavailable"
			switch err {
			case conflict:
				status, msg = 409, err.Error()
			case invalid:
				status, msg = 400, err.Error()
			case tooLarge:
				status, msg = 413, err.Error()

			}
			if !started {
				w.WriteHeader(status)
			}
			enc.Encode(map[string]string{"error": msg})
			return
		}
		if p.Gap != nil && !started && len(p.Entries) == 0 {
			w.WriteHeader(http.StatusConflict)
		}
		if err := enc.Encode(p); err != nil || !stream || p.Gap != nil {
			return
		}
		if controller.Flush() != nil {
			return
		}
		started = true
		if len(p.Entries) > 0 {
			last := p.Entries[len(p.Entries)-1]
			q.after = &cursor{p.scope, last.Height, last.Hash, last.Digest}
			q.from = last.Height + 1
			if p.Lag > 0 {
				continue
			}
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(time.Second):
		}
	}
}
