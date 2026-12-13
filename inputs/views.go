package inputs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const maxRows = 128

var identifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,62}$`)

func openViews(ctx context.Context, views []View) (*pgxpool.Pool, error) {
	dsn := os.Getenv("READNODE_QUERY_URL")
	if dsn == "" {
		return nil, errors.New("views require separate READNODE_QUERY_URL")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid READNODE_QUERY_URL")
	}
	cfg.MaxConns = 4
	cfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = "3000"
	cfg.ConnConfig.RuntimeParams["search_path"] = "pg_catalog"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, errors.New("cannot open query pool")
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for _, v := range views {
		var allowed bool
		err := pool.QueryRow(ctx, `SELECT c.relkind IN ('v','m')
 AND NOT (r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls)
 AND has_table_privilege(c.oid,'SELECT')
 AND NOT has_table_privilege(c.oid,'INSERT,UPDATE,DELETE,TRUNCATE')
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
 JOIN pg_roles r ON r.rolname=current_user WHERE n.nspname=$1 AND c.relname=$2`, v.Schema, v.View).Scan(&allowed)
		if err != nil || !allowed {
			pool.Close()
			return nil, fmt.Errorf("input %q requires a readable view and unprivileged read-only role", v.Name)
		}
	}
	return pool, nil
}

func (p *Provider) readView(ctx context.Context, v View) (observation, error) {
	var result observation
	err := pgx.BeginTxFunc(ctx, p.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		relation := pgx.Identifier{v.Schema, v.View}.Sanitize()
		rows, err := tx.Query(ctx, `SELECT CASE WHEN octet_length(payload)<=$1 THEN payload END
 FROM (SELECT row_to_json(r)::text AS payload FROM `+relation+` AS r LIMIT $2) q`, maxBytes, maxRows+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		var b bytes.Buffer
		b.WriteByte('[')
		for n := 0; rows.Next(); n++ {
			var raw []byte
			if err := rows.Scan(&raw); err != nil {
				return err
			}
			if n >= maxRows || len(raw) == 0 || b.Len()+len(raw)+2 > maxBytes {
				return errors.New("view exceeds row or size limit")
			}
			var meta struct {
				AsOf   time.Time `json:"as_of"`
				Height int64     `json:"height"`
			}
			if json.Unmarshal(raw, &meta) != nil || meta.AsOf.IsZero() || meta.AsOf.After(time.Now()) || meta.Height < 0 {
				return errors.New("invalid view metadata")
			}
			if n > 0 {
				b.WriteByte(',')
			}
			b.Write(raw)
			if n == 0 || meta.AsOf.Before(result.AsOf) {
				result.AsOf = meta.AsOf
			}
			result.Height = max(result.Height, meta.Height)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if result.AsOf.IsZero() {
			return errors.New("empty view")
		}
		b.WriteByte(']')
		result.Data = b.Bytes()
		return nil
	})
	return result, err
}
