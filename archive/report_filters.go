package archive

import (
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// Only constant SQL fragments may be added to a filter. Every client value
// (including pagination keys) goes through bind.
type filters struct {
	values      url.Values
	args        []any
	where       []string
	limit       int
	from, until time.Time
}

func (f *filters) bind(v any) string {
	f.args = append(f.args, v)
	return fmt.Sprintf("$%d", len(f.args))
}

func (f *filters) add(condition string) { f.where = append(f.where, condition) }
func (f *filters) clause() string       { return " WHERE " + strings.Join(f.where, " AND ") }

func bad(w http.ResponseWriter, msg string) {
	respond(w, http.StatusBadRequest, map[string]string{"error": msg})
}

func readFilters(w http.ResponseWriter, r *http.Request, id int64, alias string, allowed ...string) *filters {
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		bad(w, "invalid query string")
		return nil
	}
	for key, list := range values {
		if !slices.Contains(allowed, key) || len(list) != 1 || strings.TrimSpace(list[0]) == "" || len(list[0]) > 1024 || strings.ContainsRune(list[0], 0) {
			bad(w, "unknown, repeated or invalid parameter: "+key)
			return nil
		}
	}
	f := &filters{values: values, limit: 50}
	f.add(alias + ".incarnation_id=" + f.bind(id))
	if v := values.Get("limit"); v != "" {
		f.limit, err = strconv.Atoi(v)
		if err != nil || f.limit < 1 || f.limit > 200 {
			bad(w, "limit must be 1–200")
			return nil
		}
	}
	for key, dest := range map[string]*time.Time{"from": &f.from, "until": &f.until} {
		if v := values.Get(key); v != "" {
			t, err := time.Parse(time.RFC3339, v)
			if err != nil || t.IsZero() || t.UTC().Year() < 1 || t.UTC().Year() > 9999 || t.Nanosecond()%1000 != 0 {
				bad(w, key+" must be RFC3339 with at most microsecond precision")
				return nil
			}
			*dest = t.UTC()
		}
	}
	if !f.until.IsZero() && !f.from.Before(f.until) {
		bad(w, "from must precede until")
		return nil
	}
	var minHeight int64
	for _, key := range []string{"min_height", "max_height", "height"} {
		if v := values.Get(key); v != "" {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil || n <= 0 || n < minHeight || (key == "height" && (minHeight != 0 || values.Has("max_height"))) {
				bad(w, "use a positive height or an ordered min_height, max_height range")
				return nil
			}
			if key == "min_height" {
				minHeight = n
			}
			op := map[string]string{"min_height": ">=", "max_height": "<=", "height": "="}[key]
			f.add(alias + ".height" + op + f.bind(n))
		}
	}
	return f
}

// Apply both the exact timestamp and redundant month bounds to prune partitions.
func (f *filters) window(alias string) {
	if !f.from.IsZero() {
		f.add("b.block_time >= " + f.bind(f.from))
		f.add(alias + ".block_month >= " + f.bind(f.from.Format("2006-01")+"-01") + "::date")
	}
	if !f.until.IsZero() {
		f.add("b.block_time < " + f.bind(f.until))
		f.add(alias + ".block_month <= " + f.bind(f.until.Add(-time.Microsecond).Format("2006-01")+"-01") + "::date")
	}
}

func (f *filters) cursor(w http.ResponseWriter, columns ...string) bool {
	v := f.values.Get("before")
	if v == "" {
		return true
	}
	parts := strings.Split(v, ":")
	if len(parts) != len(columns) {
		bad(w, "invalid before cursor")
		return false
	}
	var params []string
	for i, p := range parts {
		bits := 32
		if i == 0 {
			bits = 64
		}
		n, err := strconv.ParseInt(p, 10, bits)
		if err != nil || n < 0 || (i == 0 && n == 0) {
			bad(w, "invalid before cursor")
			return false
		}
		params = append(params, f.bind(n))
	}
	f.add("(" + strings.Join(columns, ",") + ") < (" + strings.Join(params, ",") + ")")
	return true
}

func page[T any](a archiveAPI, w http.ResponseWriter, r *http.Request, f *filters, name, sql string, cursor func(T) string) {
	rows, err := a.db.Query(r.Context(), sql+" LIMIT "+f.bind(f.limit+1), f.args...)
	if err != nil {
		readError(w, r, err)
		return
	}
	list, err := pgx.CollectRows(rows, pgx.RowToStructByPos[T])
	if err != nil {
		readError(w, r, err)
		return
	}
	if len(list) > 0 {
		if total, ok := any(list[0]).(totalRow); ok && total.Transfers < 0 {
			reportOverflow(w)
			return
		}
	}
	next := ""
	if len(list) > f.limit {
		list = list[:f.limit]
		next = cursor(list[len(list)-1])
	}
	if list == nil {
		list = []T{}
	}
	respond(w, 200, map[string]any{name: list, "next": next})
}
