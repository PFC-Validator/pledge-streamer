package gqlapi

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"time"

	graphql "github.com/graph-gophers/graphql-go"
	"github.com/jackc/pgx/v5"
)

var errArchive = errors.New("archive query unavailable")
var errHeight = errors.New("height must be positive")

func pageSize(n *int32) (int32, error) {
	if n == nil {
		return 20, nil
	}
	if *n < 1 || *n > 100 {
		return 0, errors.New("limit must be between 1 and 100")
	}
	return *n, nil
}

// The immutable incarnation ID comes from the local archive, never the client.
// Month is part of the key on all partitioned tables.
func blockSelect(ctx context.Context) string {
	selectField := func(name, expr, fallback string) string {
		if graphql.HasSelectedField(ctx, name) {
			return expr
		}
		return fallback
	}
	return `
 SELECT b.height, upper(encode(b.block_hash,'hex')), b.block_time,
        coalesce(upper(encode(b.proposer_address,'hex')),''),
        (SELECT count(*) FROM transactions t
          WHERE (t.incarnation_id,t.block_month,t.height)=(b.incarnation_id,b.block_month,b.height)),` +
		selectField("header", "b.header::text", "NULL::text") + "," +
		selectField("lastCommit", "b.last_commit::text", "NULL::text") + "," +
		selectField("blockResults", "b.block_results::text", "NULL::text") + "," +
		selectField("txs", `ARRAY(SELECT raw_tx FROM transactions t WHERE
  (t.incarnation_id,t.block_month,t.height)=(b.incarnation_id,b.block_month,b.height)
  ORDER BY t.tx_index)`, "NULL::bytea[]") +
		` FROM blocks b WHERE b.incarnation_id=$1`
}

func scanBlock(ctx context.Context, row pgx.Row) (*Block, error) {
	var b Block
	var ts time.Time
	var txs [][]byte
	if err := row.Scan(queryRow{ctx, []any{&b.Height, &b.Hash, &ts, &b.Proposer, &b.TxCount, &b.Header, &b.LastCommit, &b.BlockResults, &txs}}); err != nil {
		return nil, err
	}
	if txs != nil {
		encoded := make([]string, len(txs))
		for i, tx := range txs {
			encoded[i] = base64.StdEncoding.EncodeToString(tx)
		}
		b.Txs = &encoded
	}
	b.Time = ts.UTC().Format(time.RFC3339Nano)
	return &b, nil
}

func (r *QueryResolver) Block(ctx context.Context, args struct{ Height *int32 }) (*Block, error) {
	if args.Height != nil && *args.Height < 1 {
		return nil, errHeight
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	query := blockSelect(ctx) + ` AND ($2::bigint IS NULL OR b.height=$2) ORDER BY b.height DESC LIMIT 1`
	b, err := scanBlock(ctx, readOne(ctx, r.db, query, r.id, args.Height))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, errArchive
	}
	return b, nil
}

func (r *QueryResolver) Blocks(ctx context.Context, args struct{ Limit, Before *int32 }) ([]*Block, error) {
	n, err := pageSize(args.Limit)
	if err != nil {
		return nil, err
	}
	if args.Before != nil && *args.Before < 1 {
		return nil, errors.New("before must be positive")
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	query := blockSelect(ctx) + ` AND ($2::bigint IS NULL OR b.height<$2) ORDER BY b.height DESC LIMIT $3`
	rows, err := readPage(ctx, r.db, query, r.id, args.Before, n)
	if err != nil {
		return nil, errArchive
	}
	defer rows.Close()
	blocks := make([]*Block, 0, n)
	for rows.Next() {
		b, err := scanBlock(ctx, rows)
		if err != nil {
			return nil, errArchive
		}
		blocks = append(blocks, b)
	}
	if rows.Err() != nil {
		return nil, errArchive
	}
	return blocks, nil
}

// Read the execution events, including nested calls, in their original order.
// The archive validates tx/result cardinality and stores each block atomically.
func (r *QueryResolver) ContractEvents(ctx context.Context, args struct {
	Height   int32
	Contract *string
}) ([]*ContractEvent, error) {
	if args.Height < 1 {
		return nil, errHeight
	}
	if args.Contract != nil && (len(*args.Contract) == 0 || len(*args.Contract) > 128) {
		return nil, errors.New("contract length must be between 1 and 128")
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var raw []byte
	var hashes []string
	err := readOne(ctx, r.db, `
  SELECT b.block_results,
    ARRAY(SELECT upper(encode(t.tx_hash,'hex')) FROM transactions t
          WHERE (t.incarnation_id,t.block_month,t.height)=(b.incarnation_id,b.block_month,b.height)
          ORDER BY t.tx_index)
  FROM blocks b WHERE b.incarnation_id=$1 AND b.height=$2`, r.id, args.Height).Scan(queryRow{ctx, []any{&raw, &hashes}})
	if errors.Is(err, pgx.ErrNoRows) {
		return []*ContractEvent{}, nil
	}
	if err != nil {
		return nil, errArchive
	}
	// Charge the projected object count before expanding event and attribute
	// slices. Counting opening braces is conservative for JSON inside strings.
	if b := budget(ctx); b != nil && b.eventObjects.Add(int64(bytes.Count(raw, []byte{'{'}))) > maxEventObjects {
		b.cancel(errBudget)
		return nil, errBudget
	}
	return archivedEvents(args.Height, args.Contract, raw, hashes)
}

type archivedEvent struct {
	Type       string
	Attributes []Attribute
}

func archivedEvents(height int32, contract *string, raw []byte, hashes []string) ([]*ContractEvent, error) {
	var b struct {
		Txs []struct {
			Code   json.Number
			Events []archivedEvent
		} `json:"txs_results"`
		Finalize []archivedEvent `json:"finalize_block_events"`
	}
	if json.Unmarshal(raw, &b) != nil || len(b.Txs) != len(hashes) {
		return nil, errArchive
	}
	out := make([]*ContractEvent, 0)
	collect := func(index int32, hash string, events []archivedEvent) {
		for j, e := range events {
			event := ContractFrom(height, hash, index, int32(j), e.Type, e.Attributes)
			if event != nil && (contract == nil || event.Contract == *contract) {
				out = append(out, event)
			}
		}
	}
	for i, tx := range b.Txs {
		// Comet can omit a zero result code or emit it as a string.
		if tx.Code == "" || tx.Code == "0" {
			collect(int32(i), hashes[i], tx.Events)
		}
	}
	collect(-1, "", b.Finalize)
	return out, nil
}
