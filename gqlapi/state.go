package gqlapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type stateChange struct {
	Height, Index         int32
	BlockHash, Store, Key string
	value                 *string
	Deleted               bool
}
type historicalState struct {
	Height           int32
	Status           string
	BlockHash, value *string
	ObservedHeight   *int32
}

func (s stateChange) Value(ctx context.Context) (*string, error)     { return textField(ctx, s.value) }
func (s historicalState) Value(ctx context.Context) (*string, error) { return textField(ctx, s.value) }

type stateRange struct {
	Profile                string
	StartHeight, EndHeight int32
}

// Only accept captures linked to a retained committed block by both ID and
// hash. The writer checks the application root before acknowledging the batch.
const captureJoin = ` FROM readnode_changes x JOIN blocks b ON
 (b.incarnation_id,b.height,b.block_hash)=(x.incarnation_id,x.height,x.block_hash) `
const captureComplete = `SELECT count(*)=($3::bigint-$2::bigint+1)` + captureJoin + `
 WHERE x.incarnation_id=$1 AND x.profile=$4 AND x.height BETWEEN $2 AND $3`
const writes = ` CROSS JOIN LATERAL (
 SELECT change, (ord-1)::int AS idx FROM jsonb_array_elements(x.changes) WITH ORDINALITY AS changes(change,ord)
 ) c `

func stateKey(key string) error {
	k, err := base64.StdEncoding.DecodeString(key)
	if err != nil || len(k) == 0 || len(k) > 8192 || base64.StdEncoding.EncodeToString(k) != key {
		return errors.New("expected nonempty canonical base64 key up to 8192 bytes")
	}
	return nil
}

func stateMatch(store string, key *string) []byte {
	item := map[string]string{"store": store}
	if key != nil {
		item["key"] = *key
	}
	match, _ := json.Marshal([]map[string]string{item})
	return match
}

func (r *QueryResolver) StateChanges(ctx context.Context, a struct {
	Profile, Store       string
	MinHeight, MaxHeight int32
	Key, Before          *string
	Limit                *int32
}) (historyPage[stateChange], error) {
	var zero historyPage[stateChange]
	f, err := historyFilter(r.id, a.MinHeight, a.MaxHeight, a.Limit)
	if err != nil {
		return zero, err
	}
	if err = reportText(&a.Profile, &a.Store); err != nil {
		return zero, err
	}
	f.add("x.profile=" + f.bind(a.Profile))
	if err = f.seek(a.Before, "idx"); err != nil {
		return zero, err
	}
	if a.Key != nil {
		if err = stateKey(*a.Key); err != nil {
			return zero, err
		}
		f.add("c.change->>'key'=" + f.bind(*a.Key))
	}
	f.add("x.changes @> " + f.bind(stateMatch(a.Store, a.Key)) + "::jsonb")
	f.add("c.change->>'store'=" + f.bind(a.Store))
	return historyQuery(ctx, r, f, `SELECT x.height,upper(encode(x.block_hash,'hex')),c.idx,c.change->>'store',c.change->>'key',
 CASE WHEN (c.change->>'delete')::boolean THEN NULL ELSE coalesce(c.change->>'value','') END,COALESCE((c.change->>'delete')::boolean,false)`+captureJoin+writes,
		"x.height DESC,c.idx DESC", captureComplete, f.args[:4], func(row pgx.CollectableRow) (stateChange, error) {
			var s stateChange
			err := row.Scan(&s.Height, &s.BlockHash, &s.Index, &s.Store, &s.Key, &s.value, &s.Deleted)
			return s, err
		}, func(s stateChange) string { return position(s.Height, 0, s.Index) })
}

// A key that has never been seen is unknown, not an empty value. Earlier
// holes do not matter after an observed write supersedes the prior value.
func (r *QueryResolver) StateAt(ctx context.Context, a struct {
	Profile, Store, Key string
	Height              int32
}) (historicalState, error) {
	out := historicalState{Height: a.Height}
	if a.Height < 1 {
		return out, errHeight
	}
	if err := reportText(&a.Profile, &a.Store); err != nil {
		return out, err
	}
	if err := stateKey(a.Key); err != nil {
		return out, err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err := readOne(ctx, r.db, `WITH latest_change AS (
 SELECT x.height,c.change->>'value' AS value,COALESCE((c.change->>'delete')::boolean,false) AS deleted,false AS baseline
 `+captureJoin+writes+`
 WHERE x.incarnation_id=$1 AND x.profile=$2 AND x.height<=$3 AND x.changes @> $4::jsonb
 AND c.change->>'store'=$5 AND c.change->>'key'=$6
 ORDER BY x.height DESC,c.idx DESC LIMIT 1
 ), latest_seed AS (
 SELECT height,replace(encode(value,'base64'),chr(10),'') AS value,value IS NULL AS deleted,true AS baseline
 FROM state_baselines WHERE incarnation_id=$1 AND profile=$2 AND height<=$3 AND store=$5
 AND key_hash=sha256(decode($6,'base64')) AND key=decode($6,'base64')
 ORDER BY height DESC LIMIT 1
 ), last_write AS (
 SELECT * FROM latest_change UNION ALL SELECT * FROM latest_seed
 ORDER BY height DESC,baseline ASC LIMIT 1
 ), target AS (
 SELECT (SELECT upper(encode(block_hash,'hex')) FROM blocks WHERE incarnation_id=$1 AND height=$3) AS hash
 ), checked AS (
 SELECT hash,l.height,l.value,CASE
 WHEN hash IS NULL THEN 'MISSING_BLOCK'
 WHEN (SELECT count(*)`+captureJoin+`WHERE x.incarnation_id=$1 AND x.profile=$2 AND x.height>coalesce(l.height,$3-1) AND x.height<=$3)
      <> ($3::bigint-coalesce(l.height,$3-1)) THEN 'CAPTURE_GAP'
 WHEN l.height IS NULL THEN 'UNKNOWN'
 WHEN l.deleted THEN 'DELETED'
 ELSE 'PRESENT' END AS status FROM target LEFT JOIN last_write l ON true)
 SELECT hash,height,status,CASE WHEN status='PRESENT' THEN coalesce(value,'') END FROM checked`,
		r.id, a.Profile, a.Height, stateMatch(a.Store, &a.Key), a.Store, a.Key).Scan(queryRow{ctx, []any{&out.BlockHash, &out.ObservedHeight, &out.Status, &out.value}})
	if err != nil {
		return historicalState{}, errArchive
	}
	return out, nil
}

func (r *QueryResolver) StateCoverage(ctx context.Context, a struct {
	MinHeight, MaxHeight int32
	Profile, Before      *string
	Limit                *int32
}) (reportPage[stateRange], error) {
	var out reportPage[stateRange]
	f, err := historyFilter(r.id, a.MinHeight, a.MaxHeight, a.Limit)
	if err != nil {
		return out, err
	}
	if err = reportText(a.Profile); err != nil {
		return out, err
	}
	if a.Profile != nil {
		f.add("x.profile=" + f.bind(*a.Profile))
	}
	condition := f.clause()
	after := ""
	if a.Before != nil {
		height, encoded, ok := strings.Cut(*a.Before, ":")
		name, e := base64.RawURLEncoding.DecodeString(encoded)
		var h int32
		_, scanErr := fmt.Sscanf(height, "%d", &h)
		profile := string(name)
		if !ok || e != nil || reportText(&profile) != nil || scanErr != nil || h < a.MinHeight || h > a.MaxHeight || fmt.Sprint(h) != height {
			return out, errors.New("invalid capture cursor")
		}
		after = " WHERE (finish,profile)<(" + f.bind(h) + "," + f.bind(profile) + ")"
	}
	q := `WITH heights AS (SELECT x.profile,x.height,x.height-row_number() OVER (PARTITION BY x.profile ORDER BY x.height) AS island` +
		captureJoin + condition + `), ranges AS (SELECT profile,min(height) AS start,max(height) AS finish FROM heights GROUP BY profile,island)
 SELECT profile,start,finish FROM ranges` + after + " ORDER BY finish DESC,profile DESC LIMIT " + f.bind(f.limit+1)
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rows, err := readPage(ctx, r.db, q, f.args...)
	if err != nil {
		return out, errArchive
	}
	out.Items, err = pgx.CollectRows(rows, scanBudgeted(ctx, pgx.RowToStructByPos[stateRange]))
	if err != nil {
		return out, errArchive
	}
	if len(out.Items) > int(f.limit) {
		out.Items = out.Items[:f.limit]
		last := out.Items[f.limit-1]
		out.Next = fmt.Sprintf("%d:%s", last.EndHeight, base64.RawURLEncoding.EncodeToString([]byte(last.Profile)))
	}
	return out, nil
}
