package archive

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const maxReads = 4

// Only serve uses this pool. Writers and migrations retain their own settings.
func OpenReader(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid archive reader configuration")
	}
	cfg.MaxConns = maxReads + 1 // leave room for readiness
	cfg.MinConns = 0
	cfg.MinIdleConns = 0
	cfg.ConnConfig.ConnectTimeout = 3 * time.Second
	params := cfg.ConnConfig.RuntimeParams
	params["default_transaction_read_only"] = "on"
	params["statement_timeout"] = "4000"
	params["lock_timeout"] = "1000"
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, errors.New("cannot configure archive reader")
	}
	if err := db.Ping(ctx); err != nil {
		db.Close()
		return nil, errors.New("archive reader unavailable")
	}
	return db, nil
}

var (
	slugPattern    = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)
	addressPattern = regexp.MustCompile(`^[a-zA-Z0-9]{1,128}$`)
	hashPattern    = regexp.MustCompile(`^[0-9a-fA-F]{64}$`)
)

func decimal(s string, bits int, allowZero bool) (int64, bool) {
	n, err := strconv.ParseInt(s, 10, bits)
	return n, err == nil && (n > 0 || allowZero && n == 0) && strconv.FormatInt(n, 10) == s
}

// Validate the entire filter set before looking up a lane. A malformed filter
// must never silently become a broader query.
type txFilters struct {
	address              string
	limit                int
	height, beforeHeight *int64
	beforeIndex          *int32
}

func parseFilters(raw string) (txFilters, bool) {
	f := txFilters{limit: 50}
	values, err := url.ParseQuery(raw)
	if err != nil {
		return f, false
	}
	for key, entries := range values {
		if len(entries) != 1 || entries[0] == "" {
			return f, false
		}
		v := entries[0]
		switch key {
		case "limit":
			n, ok := decimal(v, 32, false)
			if !ok || n > 200 {
				return f, false
			}
			f.limit = int(n)
		case "address":
			if !addressPattern.MatchString(v) {
				return f, false
			}
			f.address = v
		case "height":
			n, ok := decimal(v, 64, false)
			if !ok {
				return f, false
			}
			f.height = &n
		case "before":
			h, i, found := strings.Cut(v, ":")
			height, hok := decimal(h, 64, false)
			index, iok := decimal(i, 32, true)
			if !found || !hok || !iok {
				return f, false
			}
			idx := int32(index)
			f.beforeHeight, f.beforeIndex = &height, &idx
		default:
			return f, false
		}
	}
	return f, true
}

func badRequest(w http.ResponseWriter) {
	respond(w, http.StatusBadRequest, map[string]string{"error": "invalid archive request"})
}

func reportQueryPath(p string) bool {
	switch path.Base(p) {
	case "transactions", "transfers", "transfer-totals", "contract-cohorts":
		return true
	default:
		return false
	}
}

func bounded(next http.Handler) http.Handler {
	reads := make(chan struct{}, maxReads)
	ready := make(chan struct{}, 1)
	// Expensive reports share one slot. Preserve capacity for point reads.
	aggregates := make(chan struct{}, 1)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			respond(w, http.StatusMethodNotAllowed, map[string]string{"error": "read only"})
			return
		}
		u := r.URL
		if len(r.RequestURI) > 1024 || r.ContentLength != 0 || len(r.TransferEncoding) > 0 ||
			u.EscapedPath() != u.Path || path.Clean(u.Path) != u.Path ||
			(u.RawQuery != "" && !reportQueryPath(u.Path)) {
			badRequest(w)
			return
		}
		if u.Path != "/healthz" {
			slots := reads
			if u.Path == "/readyz" {
				slots = ready
			}
			if path.Base(u.Path) == "transfer-totals" || path.Base(u.Path) == "contract-cohorts" {
				select {
				case aggregates <- struct{}{}:
					defer func() { <-aggregates }()
				default:
					w.Header().Set("Retry-After", "1")
					respond(w, http.StatusTooManyRequests, map[string]string{"error": "report busy"})
					return
				}
			}
			select {
			case slots <- struct{}{}:
				defer func() { <-slots }()
			default:
				w.Header().Set("Retry-After", "1")
				respond(w, http.StatusTooManyRequests, map[string]string{"error": "archive busy"})
				return
			}
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
