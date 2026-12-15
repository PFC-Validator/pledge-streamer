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

// Keys are one-based to distinguish the start of a height from item (0,0).
type itemKey struct {
	Tx    int64 `json:"tx"`
	Index int64 `json:"index"`
}

func (k itemKey) valid() bool {
	return k == (itemKey{}) || (k.Tx > 0 && k.Tx <= 1<<31 && k.Index > 0 && k.Index <= 1<<31)
}

type cursor struct {
	scope
	Height int64   `json:"height"`
	Hash   string  `json:"block_hash"`
	Digest string  `json:"digest"`
	Start  itemKey `json:"start,omitzero"`
	Next   itemKey `json:"next,omitzero"`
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
		if !c.Start.valid() || !c.Next.valid() || (needsProfile && (c.Start != (itemKey{}) || c.Next != (itemKey{}))) {
			return q, invalid
		}
		q.after = &c
		q.from = c.resumeHeight()
	}
	return q, nil
}

type interval struct {
	Start int64 `json:"start_height"`
	End   int64 `json:"end_height"`
}

func (c cursor) resumeHeight() int64 {
	if c.Next != (itemKey{}) {
		return c.Height
	}
	return c.Height + 1
}

type entry struct {
	Start  itemKey         `json:"start,omitzero"`
	Next   itemKey         `json:"next,omitzero"`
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

const budget = 16 << 20
const chunkRows = 4096

// Each topic returns ordered rows. Never aggregate the whole height in SQL.
var views = map[string]string{
	"transfers": `SELECT t.tx_index,t.transfer_index,jsonb_build_object(
 'tx_index',t.tx_index,'transfer_index',t.transfer_index,'event_index',t.event_index,
 'sender',t.sender,'recipient',t.recipient,'denom',t.denom,'amount',t.amount::text)
 FROM transfers t WHERE t.incarnation_id=$1 AND t.block_month=$2 AND t.height=$3
 AND (t.tx_index,t.transfer_index)>($4,$5) ORDER BY t.tx_index,t.transfer_index LIMIT $6`,
	"contracts": `SELECT m.tx_index,m.message_index,jsonb_build_object(
 'tx_index',m.tx_index,'message_index',m.message_index,'contract',m.contract_address,
 'sender',m.sender,'type_url',m.type_url,'body',m.body,'result_code',t.result_code)
 FROM messages m JOIN transactions t USING(incarnation_id,block_month,height,tx_index)
 WHERE m.incarnation_id=$1 AND m.block_month=$2 AND m.height=$3 AND m.contract_address IS NOT NULL
 AND (m.tx_index,m.message_index)>($4,$5) ORDER BY m.tx_index,m.message_index LIMIT $6`,
	"state": `SELECT changes FROM readnode_changes WHERE incarnation_id=$1 AND height=$2 AND block_hash=decode($3,'hex') AND profile=$4`,
}

type block struct {
	Height       int64
	Hash, Parent string
	Month        time.Time
}

func (e entry) cursor(sc scope) cursor {
	return cursor{scope: sc, Height: e.Height, Hash: e.Hash, Digest: e.Digest, Start: e.Start, Next: e.Next}
}

func (s service) chunk(ctx context.Context, tx pgx.Tx, b block, q query, start itemKey) (entry, error) {
	e := entry{Height: b.Height, Hash: b.Hash, Start: start}
	if q.topic == "state" {
		err := tx.QueryRow(ctx, views[q.topic], s.id, b.Height, b.Hash, q.profile).Scan(&e.Items)
		if errors.Is(err, pgx.ErrNoRows) {
			return e, nil
		}
		if err != nil {
			return e, err
		}
		if len(e.Items) == 0 || e.Items[0] != '[' {
			e.Items = nil
			return e, nil
		}
		if len(e.Items) > budget {
			return e, tooLarge
		}
	} else {
		rows, err := tx.Query(ctx, views[q.topic], s.id, b.Month, b.Height, start.Tx-1, start.Index-1, chunkRows+1)
		if err != nil {
			return e, err
		}
		defer rows.Close()
		e.Items = json.RawMessage{'['}
		last := start
		for n := 0; rows.Next(); n++ {
			var key itemKey
			var item json.RawMessage
			if err := rows.Scan(&key.Tx, &key.Index, &item); err != nil {
				return e, err
			}
			if n == chunkRows || len(e.Items)+len(item)+2 > budget {
				if n == 0 {
					return e, tooLarge
				}
				e.Next = last
				break
			}
			if n > 0 {
				e.Items = append(e.Items, ',')
			}
			e.Items = append(e.Items, item...)
			last = itemKey{key.Tx + 1, key.Index + 1}
		}
		if err := rows.Err(); err != nil {
			return e, err
		}
		e.Items = append(e.Items, ']')
	}
	compact, err := json.Marshal(e.Items)
	if err != nil {
		return e, err
	}
	if len(compact) > budget {
		return e, tooLarge
	}
	e.Items = compact
	hash := sha256.Sum256(compact)
	e.Digest = hex.EncodeToString(hash[:])
	return e, nil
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
		first = q.after.Height
	}
	last := min(p.Tip, next+min(q.limit-1, math.MaxInt64-next))
	if next < p.Earliest {
		p.Gap = &interval{next, min(p.Earliest-1, next+min(q.limit-1, math.MaxInt64-next))}
		return p, nil
	}
	if first > last {
		return p, nil
	}
	rows, err := tx.Query(ctx, `SELECT height,encode(block_hash,'hex'),COALESCE(encode(parent_hash,'hex'),''),block_month
 FROM blocks WHERE incarnation_id=$1 AND height BETWEEN $2 AND $3 ORDER BY height`, s.id, first, last)
	if err != nil {
		return p, err
	}
	blocks, err := pgx.CollectRows(rows, pgx.RowToStructByPos[block])
	if err != nil {
		return p, err
	}
	previous := ""
	if q.after != nil {
		previous = q.after.Hash
	}
	expect, total := first, 0
	for _, b := range blocks {
		if b.Height != expect {
			p.Gap = &interval{expect, b.Height - 1}
			return p, nil
		}
		expect++
		var start itemKey
		if q.after != nil && b.Height == q.after.Height {
			prior, err := s.chunk(ctx, tx, b, q, q.after.Start)
			if err != nil {
				return p, err
			}
			if prior.cursor(p.scope) != *q.after {
				return p, conflict
			}
			if b.Height < next {
				continue
			}
			start = q.after.Next
		} else if previous != "" && b.Parent != previous {
			return p, conflict
		}
		e, err := s.chunk(ctx, tx, b, q, start)
		if err != nil {
			return p, err
		}
		if e.Items == nil {
			p.Gap = &interval{b.Height, b.Height}
			return p, nil
		}
		total += len(e.Items)
		if total > budget {
			return p, nil
		}
		previous = b.Hash
		p.Entries = append(p.Entries, e)
		p.After = e.cursor(p.scope).encode()
		p.Lag = p.Tip - e.Height
		if e.Next != (itemKey{}) {
			p.Lag++
			return p, nil
		}
	}
	if expect <= last {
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
			c := last.cursor(p.scope)
			q.after = &c
			q.from = c.resumeHeight()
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
