package archive

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type archiveAPI struct{ db *pgxpool.Pool }

type laneRow struct {
	Slug         string `json:"slug"`
	Incarnation  int    `json:"incarnation"`
	ChainID      string `json:"chain_id"`
	AnchorHeight int64  `json:"anchor_height"`
	AnchorHash   string `json:"anchor_hash"`
}

type heightRange struct {
	Start int64 `json:"start_height"`
	End   int64 `json:"end_height"`
}

type txRow struct {
	Hash       string    `json:"hash"`
	Height     int64     `json:"height"`
	Index      int       `json:"tx_index"`
	Time       time.Time `json:"block_time"`
	ResultCode int64     `json:"result_code"`
	GasWanted  int64     `json:"gas_wanted"`
	GasUsed    int64     `json:"gas_used"`
	Memo       *string   `json:"memo,omitempty"`
	Roles      []string  `json:"roles,omitempty"`
}

const txColumns = `upper(encode(t.tx_hash, 'hex')), t.height, t.tx_index, b.block_time,
	t.result_code, t.gas_wanted, t.gas_used, t.memo`

func (t *txRow) scanValues() []any {
	return []any{&t.Hash, &t.Height, &t.Index, &t.Time, &t.ResultCode, &t.GasWanted, &t.GasUsed, &t.Memo}
}

func Handler(db *pgxpool.Pool) http.Handler { return archiveAPI{db: db}.routes() }

func Serve(ctx context.Context, addr string, db *pgxpool.Pool) error {
	server := &http.Server{
		Addr: addr, Handler: archiveAPI{db: db}.routes(),
		ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 8 << 10,
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			_ = server.Close()
		}
	})
	slog.Info("archive API listening", "address", addr)
	err := server.ListenAndServe()
	if !stop() {
		<-done
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (a archiveAPI) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		respond(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if a.db.Ping(ctx) != nil {
			respond(w, http.StatusServiceUnavailable, map[string]string{"error": "database unavailable"})
			return
		}
		respond(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	mux.HandleFunc("GET /v1/lanes", a.lanes)
	mux.HandleFunc("GET /v1/{lane}/{incarnation}/coverage", a.withLane(a.coverage))
	mux.HandleFunc("GET /v1/{lane}/{incarnation}/transfers", a.withLane(a.transfers))
	mux.HandleFunc("GET /v1/{lane}/{incarnation}/transfer-totals", a.withLane(a.totals))
	mux.HandleFunc("GET /v1/{lane}/{incarnation}/contract-cohorts", a.withLane(a.cohorts))
	mux.HandleFunc("GET /v1/{lane}/{incarnation}/transactions", a.listTransactions)
	mux.HandleFunc("GET /v1/{lane}/{incarnation}/transactions/{hash}", a.lookupTransaction)
	mux.HandleFunc("GET /v1/{lane}/{incarnation}/blocks/{height}", a.lookupBlock)
	return bounded(mux)
}

func (a archiveAPI) withLane(handler func(http.ResponseWriter, *http.Request, int64)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		incarnation, ok := decimal(r.PathValue("incarnation"), 32, false)
		if !ok || !slugPattern.MatchString(r.PathValue("lane")) {
			badRequest(w)
			return
		}
		var id int64
		err := a.db.QueryRow(r.Context(), `SELECT i.id
			FROM incarnations i CROSS JOIN lane_details l WHERE l.slug = $1 AND i.incarnation = $2`,
			r.PathValue("lane"), incarnation).Scan(&id)
		if err != nil {
			readError(w, r, err)
			return
		}
		handler(w, r, id)
	}
}

func (a archiveAPI) lanes(w http.ResponseWriter, r *http.Request) {
	rows, err := a.db.Query(r.Context(), `SELECT l.slug, i.incarnation, i.chain_id,
		i.anchor_height, upper(encode(i.anchor_hash, 'hex'))
		FROM incarnations i CROSS JOIN lane_details l ORDER BY i.incarnation`)
	if err != nil {
		readError(w, r, err)
		return
	}
	defer rows.Close()
	list := make([]laneRow, 0)
	for rows.Next() {
		var row laneRow
		if err := rows.Scan(&row.Slug, &row.Incarnation, &row.ChainID, &row.AnchorHeight, &row.AnchorHash); err != nil {
			readError(w, r, err)
			return
		}
		list = append(list, row)
	}
	if err := rows.Err(); err != nil {
		readError(w, r, err)
		return
	}
	respond(w, http.StatusOK, list)
}

func (a archiveAPI) coverage(w http.ResponseWriter, r *http.Request, incarnationID int64) {
	rows, err := a.db.Query(r.Context(), `SELECT start_height, end_height FROM coverage_ranges
		WHERE incarnation_id = $1 ORDER BY start_height`, incarnationID)
	if err != nil {
		readError(w, r, err)
		return
	}
	defer rows.Close()
	ranges := make([]heightRange, 0)
	for rows.Next() {
		var interval heightRange
		if err := rows.Scan(&interval.Start, &interval.End); err != nil {
			readError(w, r, err)
			return
		}
		ranges = append(ranges, interval)
	}
	if err := rows.Err(); err != nil {
		readError(w, r, err)
		return
	}
	respond(w, http.StatusOK, map[string]any{"ranges": ranges})
}

func (a archiveAPI) lookupTransaction(w http.ResponseWriter, r *http.Request) {
	if !hashPattern.MatchString(r.PathValue("hash")) {
		badRequest(w)
		return
	}
	a.withLane(a.transaction)(w, r)
}

func (a archiveAPI) transaction(w http.ResponseWriter, r *http.Request, incarnationID int64) {
	hash, _ := hex.DecodeString(r.PathValue("hash"))
	var row txRow
	var raw []byte
	var result, messages json.RawMessage
	err := a.db.QueryRow(r.Context(), `
		SELECT `+txColumns+`, t.raw_tx,
			COALESCE(b.block_results->'txs_results'->t.tx_index, 'null'::jsonb),
			COALESCE((SELECT jsonb_agg(m.body ORDER BY m.message_index)
				FROM messages m WHERE (m.incarnation_id,m.block_month,m.height,m.tx_index) =
					(t.incarnation_id,t.block_month,t.height,t.tx_index)), '[]'::jsonb)
		FROM transactions t
		JOIN blocks b USING (incarnation_id, block_month, height)
		WHERE t.incarnation_id = $1 AND t.tx_hash = $2
		ORDER BY t.height DESC, t.tx_index DESC LIMIT 1`, incarnationID, hash).
		Scan(append(row.scanValues(), &raw, &result, &messages)...)
	if err != nil {
		readError(w, r, err)
		return
	}
	respond(w, http.StatusOK, struct {
		txRow
		Raw      []byte          `json:"raw_tx"`
		Result   json.RawMessage `json:"result"`
		Messages json.RawMessage `json:"messages"`
	}{txRow: row, Raw: raw, Result: result, Messages: messages})
}

func (a archiveAPI) listTransactions(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Has("expand") {
		a.listReportTransactions(w, r)
		return
	}
	f, ok := parseFilters(r.URL.RawQuery)
	if !ok {
		badRequest(w)
		return
	}
	a.withLane(func(w http.ResponseWriter, r *http.Request, id int64) {
		a.transactions(w, r, id, f)
	})(w, r)
}

func (a archiveAPI) transactions(w http.ResponseWriter, r *http.Request, incarnationID int64, f txFilters) {
	// Both query shapes are constants. Every filter and pagination value is a bind parameter.
	const source = ` FROM transactions t JOIN blocks b USING (incarnation_id, block_month, height)`
	const predicate = ` WHERE t.incarnation_id = $1 AND ($3::bigint IS NULL OR (t.height,t.tx_index) < ($3,$4::integer))
  AND ($5::bigint IS NULL OR t.height = $5)`
	const order = ` ORDER BY t.height DESC,t.tx_index DESC LIMIT $2`
	const allSQL = "SELECT " + txColumns + source + predicate + order
	const accountSQL = "SELECT " + txColumns + ", aa.roles" + source +
		" JOIN account_activity aa USING (incarnation_id, block_month, height, tx_index)" +
		predicate + " AND aa.address = $6" + order
	limit, address := f.limit, f.address
	args := []any{incarnationID, limit + 1, f.beforeHeight, f.beforeIndex, f.height}
	query := allSQL
	if address != "" {
		args = append(args, address)
		query = accountSQL
	}
	rows, err := a.db.Query(r.Context(), query, args...)
	if err != nil {
		readError(w, r, err)
		return
	}
	defer rows.Close()
	list := make([]txRow, 0, limit+1)
	for rows.Next() {
		var row txRow
		values := row.scanValues()
		if address != "" {
			values = append(values, &row.Roles)
		}
		if err := rows.Scan(values...); err != nil {
			readError(w, r, err)
			return
		}
		list = append(list, row)
	}
	if err := rows.Err(); err != nil {
		readError(w, r, err)
		return
	}
	next := ""
	if len(list) > limit {
		list = list[:limit]
		last := list[len(list)-1]
		next = fmt.Sprintf("%d:%d", last.Height, last.Index)
	}
	respond(w, http.StatusOK, map[string]any{"transactions": list, "next": next})
}

func (a archiveAPI) lookupBlock(w http.ResponseWriter, r *http.Request) {
	height, ok := decimal(r.PathValue("height"), 64, false)
	if !ok {
		badRequest(w)
		return
	}
	a.withLane(func(w http.ResponseWriter, r *http.Request, id int64) {
		a.block(w, r, id, height)
	})(w, r)
}

func (a archiveAPI) block(w http.ResponseWriter, r *http.Request, incarnationID, height int64) {
	var txs [][]byte
	var header, commit, results json.RawMessage
	var hash string
	err := a.db.QueryRow(r.Context(), `SELECT upper(encode(block_hash, 'hex')), header,
		COALESCE(last_commit, 'null'::jsonb), block_results,
   ARRAY(SELECT t.raw_tx FROM transactions t WHERE (t.incarnation_id,t.block_month,t.height) =
    (b.incarnation_id,b.block_month,b.height) ORDER BY t.tx_index)
   FROM blocks b WHERE b.incarnation_id = $1 AND b.height = $2`, incarnationID, height).Scan(&hash, &header, &commit, &results, &txs)
	if err != nil {
		readError(w, r, err)
		return
	}
	respond(w, http.StatusOK, map[string]any{
		"height": height, "hash": hash, "header": header, "last_commit": commit, "block_results": results, "txs": txs,
	})
}

func readError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, pgx.ErrNoRows) {
		respond(w, http.StatusNotFound, map[string]string{"error": "record absent from archive"})
		return
	}
	if !errors.Is(r.Context().Err(), context.Canceled) {
		slog.Warn("archive query failed", "route", r.Pattern, "timeout", errors.Is(r.Context().Err(), context.DeadlineExceeded))
	}
	respond(w, http.StatusServiceUnavailable, map[string]string{"error": "archive query unavailable"})
}

func respond(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		slog.Debug("archive response interrupted", "error", err)
	}
}
