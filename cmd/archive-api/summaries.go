package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/store"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	summaryName    = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,62}$`)
	summaryHash    = regexp.MustCompile(`^[0-9a-f]{64}$`)
	noModule       = errors.New("summary_not_configured")
	cursorMismatch = errors.New("cursor_mismatch")
	cursorExpired  = errors.New("cursor_expired")
	missingReceipt = errors.New("summary_unavailable")
)

// The cursor names the last delivered rollup receipt. It is a resume marker,
// never a credential. Revalidate both the scope and stored receipt on resume.
type summaryCursor struct {
	Scope  string `json:"scope"`
	Height int64  `json:"height"`
	ID     string `json:"receipt_id"`
}

func (c summaryCursor) encode() string {
	b, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(b)
}

type summaryQuery struct {
	name           string
	version, limit int
	after          summaryCursor
}

func parseSummary(raw string) (summaryQuery, bool) {
	q := summaryQuery{limit: 32}
	v, err := url.ParseQuery(raw)
	if err != nil {
		return q, false
	}
	for k, values := range v {
		if len(values) != 1 || values[0] == "" {
			return q, false
		}
		val := values[0]
		switch k {
		case "name":
			if !summaryName.MatchString(val) {
				return q, false
			}
			q.name = val
		case "version", "limit":
			n, err := strconv.ParseInt(val, 10, 32)
			if err != nil || n < 1 || strconv.FormatInt(n, 10) != val {
				return q, false
			}
			if k == "version" {
				q.version = int(n)
			} else {
				if n > 64 {
					return q, false
				}
				q.limit = int(n)
			}
		case "after":
			if len(val) > 512 {
				return q, false
			}
			b, err := base64.RawURLEncoding.DecodeString(val)
			if err != nil || json.Unmarshal(b, &q.after) != nil || !summaryHash.MatchString(q.after.Scope) ||
				!summaryHash.MatchString(q.after.ID) || q.after.Height <= 0 || q.after.encode() != val {
				return q, false
			}
		default:
			return q, false
		}
	}
	return q, q.name != "" && q.version > 0
}

type summaryReceipt struct {
	ID      string          `json:"receipt_id"`
	From    int64           `json:"from_height"`
	Through int64           `json:"through_height"`
	Block   string          `json:"block_hash"`
	Input   string          `json:"input_sha256"`
	Summary json.RawMessage `json:"summary"`
}

type summaryPage struct {
	Schema      int              `json:"schema"`
	Lane        string           `json:"lane"`
	Chain       string           `json:"chain_id"`
	Incarnation int              `json:"incarnation"`
	Name        string           `json:"name"`
	Version     int              `json:"version"`
	Code        string           `json:"code_sha256"`
	Start       int64            `json:"start_height"`
	Expired     int64            `json:"expired_through"`
	ReceiptFrom int64            `json:"receipt_from"`
	Next        int64            `json:"next_height"`
	Receipts    []summaryReceipt `json:"receipts"`
	After       string           `json:"after,omitempty"`
	More        bool             `json:"more"`
}

// A single MVCC snapshot covers the module watermark, previous receipt and
// returned page. Concurrent publication or pruning cannot split a response.
func readSummaries(ctx context.Context, db *pgxpool.Pool, lane store.Lane, id int64, q summaryQuery) (summaryPage, error) {
	p := summaryPage{Schema: 1, Lane: lane.Slug, Chain: lane.ChainID, Incarnation: lane.Incarnation, Name: q.name, Version: q.version, Receipts: []summaryReceipt{}}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return p, err
	}
	defer tx.Rollback(ctx)
	var modules, receipts bool
	if err = tx.QueryRow(ctx, `SELECT to_regclass('archive_aggregators') IS NOT NULL,
   to_regclass('archive_receipts') IS NOT NULL`).Scan(&modules, &receipts); err != nil {
		return p, err
	}
	if !modules && !receipts {
		return p, noModule
	}
	if !modules || !receipts {
		return p, missingReceipt
	}
	var profile string
	err = tx.QueryRow(ctx, `SELECT code_sha256,start_height,expired_through,receipt_from,next_height,coalesce(store_profile,'')
  FROM archive_aggregators WHERE incarnation_id=$1 AND name=$2 AND version=$3`, id, q.name, q.version).
		Scan(&p.Code, &p.Start, &p.Expired, &p.ReceiptFrom, &p.Next, &profile)
	if errors.Is(err, pgx.ErrNoRows) {
		return p, noModule
	}
	if err != nil {
		return p, err
	}
	if !summaryHash.MatchString(p.Code) || p.Start <= 0 || p.Expired < 0 || p.Expired >= p.ReceiptFrom ||
		p.ReceiptFrom < p.Start || p.Next < p.ReceiptFrom {
		return p, missingReceipt
	}
	raw, _ := json.Marshal([]any{p.Schema, lane, q.name, q.version, p.Code, p.Start, profile})
	digest := sha256.Sum256(raw)
	scope := hex.EncodeToString(digest[:])
	expected := max(p.Start, p.Expired+1)
	if q.after.ID != "" {
		if q.after.Scope != scope || q.after.Height >= p.ReceiptFrom {
			return p, cursorMismatch
		}
		if q.after.Height <= p.Expired {
			return p, cursorExpired
		}
		var prior string
		err = tx.QueryRow(ctx, `SELECT receipt_id FROM archive_receipts WHERE incarnation_id=$1 AND name=$2
    AND version=$3 AND through_height=$4`, id, q.name, q.version, q.after.Height).Scan(&prior)
		if errors.Is(err, pgx.ErrNoRows) {
			return p, cursorMismatch
		}
		if err != nil {
			return p, err
		}
		if prior != q.after.ID {
			return p, cursorMismatch
		}
		expected = q.after.Height + 1
		p.After = q.after.encode()
	}
	rows, err := tx.Query(ctx, `SELECT receipt_id,from_height,through_height,block_hash,input_sha256,summary,code_sha256
   FROM archive_receipts WHERE incarnation_id=$1 AND name=$2 AND version=$3 AND through_height>$4
   AND block_month>=coalesce((SELECT first_keep_month FROM archive_retention WHERE singleton),'-infinity'::date)
   ORDER BY through_height LIMIT $5`, id, q.name, q.version, q.after.Height, q.limit)
	if err != nil {
		return p, err
	}
	defer rows.Close()
	for rows.Next() {
		var r summaryReceipt
		var code string
		if err = rows.Scan(&r.ID, &r.From, &r.Through, &r.Block, &r.Input, &r.Summary, &code); err != nil {
			return p, err
		}
		if r.From != expected || r.Through < r.From || r.Through >= p.ReceiptFrom || code != p.Code ||
			!summaryHash.MatchString(r.ID) || !summaryHash.MatchString(r.Block) || !summaryHash.MatchString(r.Input) {
			return p, missingReceipt
		}
		p.Receipts = append(p.Receipts, r)
		p.After = summaryCursor{scope, r.Through, r.ID}.encode()
		expected = r.Through + 1
	}
	if err = rows.Err(); err != nil {
		return p, err
	}
	p.More = expected < p.ReceiptFrom
	if p.More && len(p.Receipts) < q.limit {
		return p, missingReceipt
	}
	return p, nil
}

func summaries(db *pgxpool.Pool, lane store.Lane, id int64) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		fail := func(status int, reason string) {
			w.WriteHeader(status)
			_ = enc.Encode(map[string]string{"error": reason})
		}
		q, ok := parseSummary(r.URL.RawQuery)
		if !ok {
			fail(400, "invalid_parameters")
			return
		}
		p, err := readSummaries(r.Context(), db, lane, id, q)
		switch err {
		case nil:
			_ = enc.Encode(p)
		case noModule:
			fail(404, err.Error())
		case cursorMismatch:
			fail(409, err.Error())
		case cursorExpired:
			fail(410, err.Error())
		default:
			fail(503, missingReceipt.Error())
		}
	}
}
