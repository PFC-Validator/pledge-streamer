package appviews

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/PFC-Validator/pledge-streamer/archive"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Persist sparse checkpoints separately from the complete store-change
// journal. SeedState checks the archived block ID and post-commit root.
func (p *Plan) Persist(ctx context.Context, a *archive.Archive, s *Sample) error {
	if a == nil || a.Lane().Slug != p.Slug || a.Lane().ChainID != p.ChainID || s == nil {
		return errors.New("state view archive mismatch")
	}
	records := make([]archive.StateRecord, 0, len(p.Queries))
	for _, q := range p.Queries {
		v := s.Values[q.Name]
		if !json.Valid(v) || len(v) > MaxResponse {
			return errors.New("incomplete view checkpoint")
		}
		records = append(records, archive.StateRecord{Store: Store, Key: []byte(q.Name), Value: v})
	}
	return a.SeedState(ctx, s.Height, s.Hash, s.AppHash, p.Profile(), records)
}

// Archived returns an exact observation or the newest retained observation.
// Never interpolate across a missing checkpoint or substitute a live answer.
func (p *Plan) Archived(ctx context.Context, db *pgxpool.Pool, id int64, name string, height *int32) (*Sample, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var s Sample
	var raw []byte
	err := db.QueryRow(ctx, `SELECT v.height,b.block_hash,b.block_time,v.value
 FROM state_baselines v JOIN blocks b USING(incarnation_id,block_month,height)
 JOIN incarnations i ON i.id=v.incarnation_id CROSS JOIN lane_details l
 WHERE v.incarnation_id=$1 AND v.profile=$2 AND v.store=$3 AND v.key_hash=sha256($4::bytea) AND v.key=$4
 AND i.chain_id=$5 AND l.slug=$6 AND ($7::bigint IS NULL OR v.height=$7)
 ORDER BY v.height DESC LIMIT 1`, id, p.Profile(), Store, []byte(name), p.ChainID, p.Slug, height).Scan(&s.Height, &s.Hash, &s.Time, &raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(raw) > MaxResponse || !json.Valid(raw) {
		return nil, errors.New("invalid archived view")
	}
	s.Values = map[string]json.RawMessage{name: raw}
	return &s, nil
}
