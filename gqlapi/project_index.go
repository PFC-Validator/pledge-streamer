package gqlapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const projectDDL = `
CREATE TABLE IF NOT EXISTS project_progress (
 path text PRIMARY KEY, digest text NOT NULL UNIQUE, through_height integer NOT NULL
);
CREATE TABLE IF NOT EXISTS project_events (
 digest text NOT NULL REFERENCES project_progress(digest),
 collection text NOT NULL, height integer NOT NULL, tx_index integer NOT NULL, event_index integer NOT NULL,
 tx_hash text NOT NULL, fields jsonb NOT NULL,
 PRIMARY KEY(digest,collection,height,tx_index,event_index)
);
CREATE INDEX IF NOT EXISTS project_events_filter ON project_events USING gin(fields jsonb_path_ops);
`

// Open verifies the immutable source before creating any project state.
// A changed definition needs a new version even if the name is unchanged.
func (p *Project) Open(ctx context.Context, source, index *pgxpool.Pool) error {
	l := p.lane
	var id int64
	err := source.QueryRow(ctx, `SELECT i.id FROM incarnations i CROSS JOIN lane_details l
 WHERE l.singleton AND l.slug=$1 AND i.chain_id=$2 AND i.incarnation=$3
 AND i.anchor_height=$4 AND i.anchor_hash=decode($5,'hex')
 AND current_setting('transaction_read_only')='on'`, l.Slug, l.ChainID, l.Incarnation, l.AnchorHeight, l.AnchorHash).Scan(&id)
	if err != nil {
		return errors.New("expected the pinned read-only archive")
	}
	err = pgx.BeginFunc(ctx, index, func(tx pgx.Tx) error {
		var archiveSchema bool
		if err := tx.QueryRow(ctx, `SELECT to_regclass('incarnations') IS NOT NULL OR to_regclass('lane_details') IS NOT NULL`).Scan(&archiveSchema); err != nil {
			return err
		}
		if archiveSchema {
			return errors.New("project storage must use a separate database or isolated schema")
		}
		if _, err := tx.Exec(ctx, projectDDL); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO project_progress(path,digest,through_height) VALUES($1,$2,$3) ON CONFLICT(path) DO NOTHING`, p.path, p.digest, p.plan.Source.FromHeight-1); err != nil {
			return err
		}
		var digest string
		if err := tx.QueryRow(ctx, "SELECT digest FROM project_progress WHERE path=$1", p.path).Scan(&digest); err != nil {
			return err
		}
		if digest != p.digest {
			return errors.New("project definition or source changed, increment version")
		}
		return nil
	})
	if err != nil {
		return err
	}
	p.source, p.index, p.id = source, index, id
	return nil
}

type indexStatus struct{ FromHeight, ThroughHeight, ArchiveHeight int32 }

func (p *Project) status(ctx context.Context) (indexStatus, error) {
	s := indexStatus{FromHeight: p.plan.Source.FromHeight}
	if err := p.index.QueryRow(ctx, "SELECT through_height FROM project_progress WHERE digest=$1", p.digest).Scan(&s.ThroughHeight); err != nil {
		return s, errArchive
	}
	if err := p.source.QueryRow(ctx, "SELECT next_height-1 FROM live_cursors WHERE incarnation_id=$1", p.id).Scan(&s.ArchiveHeight); err != nil {
		return s, errArchive
	}
	if s.ThroughHeight >= s.FromHeight && s.ThroughHeight > s.ArchiveHeight {
		return s, errArchive
	}
	return s, nil
}

// Ready requires the index to cover the first requested block and be within
// one batch of the live archive. It does not establish chain freshness.
func (p *Project) Ready(ctx context.Context) bool {
	s, err := p.status(ctx)
	return err == nil && s.ThroughHeight >= s.FromHeight && s.ArchiveHeight-s.ThroughHeight <= batchHeights
}

const batchHeights = 32

// Step commits one contiguous batch with its checkpoint. A missing or
// malformed block aborts the batch; no live observation window is consulted.
func (p *Project) Step(ctx context.Context) (bool, error) {
	s, err := p.status(ctx)
	if err != nil || s.ThroughHeight >= s.ArchiveHeight {
		return false, err
	}
	end := int32(min(int64(s.ThroughHeight)+batchHeights, int64(s.ArchiveHeight)))
	rows, err := p.source.Query(ctx, `SELECT b.height,b.block_results->'txs_results',
 ARRAY(SELECT upper(encode(t.tx_hash,'hex')) FROM transactions t WHERE t.incarnation_id=b.incarnation_id
 AND t.height=b.height AND t.block_month=b.block_month ORDER BY t.tx_index)
 FROM blocks b WHERE b.incarnation_id=$1 AND b.height>$2 AND b.height<=$3 ORDER BY b.height`, p.id, s.ThroughHeight, end)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	err = pgx.BeginFunc(ctx, p.index, func(tx pgx.Tx) error {
		// Serialize competing consumers for the same project version.
		result, err := tx.Exec(ctx, `UPDATE project_progress SET through_height=$1 WHERE digest=$2 AND through_height=$3`, end, p.digest, s.ThroughHeight)
		if err != nil {
			return err
		}
		if result.RowsAffected() != 1 {
			return errors.New("project cursor changed")
		}
		last := s.ThroughHeight
		for rows.Next() {
			var height int32
			var raw []byte
			var hashes []string
			if err := rows.Scan(&height, &raw, &hashes); err != nil {
				return err
			}
			if height != last+1 {
				return fmt.Errorf("missing or duplicate block after %d", last)
			}
			if err := p.indexBlock(ctx, tx, height, raw, hashes); err != nil {
				return fmt.Errorf("height %d: %w", height, err)
			}
			last = height
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if last != end {
			return fmt.Errorf("archive coverage stops at %d before %d", last, end)
		}
		return nil
	})
	return end < s.ArchiveHeight, err
}

func (p *Project) indexBlock(ctx context.Context, tx pgx.Tx, height int32, raw []byte, hashes []string) error {
	var results []struct {
		Code   json.Number
		Events []veronaEvent
	}
	if len(raw) > 0 {
		if len(raw) > 16<<20 || json.Unmarshal(raw, &results) != nil {
			return errors.New("oversized or invalid block results")
		}
	}
	if len(hashes) != len(results) {
		return errors.New("transaction count mismatch")
	}
	batch := new(pgx.Batch)
	for ti, r := range results {
		if r.Code != "" && r.Code != "0" {
			continue
		}
		for ei, event := range r.Events {
			for _, c := range p.plan.Collections {
				if event.Type != c.Where.EventType {
					continue
				}
				fields, err := c.project(event)
				if err != nil {
					return err
				}
				batch.Queue(`INSERT INTO project_events(digest,collection,height,tx_index,event_index,tx_hash,fields) VALUES($1,$2,$3,$4,$5,$6,$7)`, p.digest, c.Name, height, ti, ei, hashes[ti], fields)
				if batch.Len() > 8192 {
					return errors.New("too many matching events in one block")
				}
			}
		}
	}
	if batch.Len() == 0 {
		return nil
	}
	return tx.SendBatch(ctx, batch).Close()
}

func (c collection) project(e veronaEvent) (map[string]string, error) {
	out := map[string]string{}
	for name, f := range c.Fields {
		for _, a := range e.Attributes {
			if a.Key != f.Attribute {
				continue
			}
			if _, exists := out[name]; exists {
				return nil, fmt.Errorf("duplicate attribute for %s.%s", c.Name, name)
			}
			value := a.Value
			// Cosmos typed events encode strings as JSON inside the attribute.
			if strings.HasPrefix(value, `"`) && json.Unmarshal([]byte(value), &value) != nil {
				return nil, fmt.Errorf("invalid quoted value for %s.%s", c.Name, name)
			}
			if len(value) > 512 || strings.ContainsRune(value, 0) {
				return nil, fmt.Errorf("invalid value for %s.%s", c.Name, name)
			}
			out[name] = value
		}
		if f.Required && out[name] == "" {
			return nil, fmt.Errorf("missing %s.%s", c.Name, name)
		}
	}
	return out, nil
}
