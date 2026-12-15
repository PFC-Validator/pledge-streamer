package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/PFC-Validator/pledge-streamer/internal/txwire"
	"github.com/jackc/pgx/v5"
)

// queueHistory is identical for initial ingestion and local archive replay.
// Event -1 is the block finalizer and has no transaction hash.
func queueHistory(batch *pgx.Batch, id int64, b preparedBlock) bool {
	events := func(index int, es []event) {
		for j, e := range es {
			contract := e.value("_contract_address")
			if contract == "" || len(contract) > 512 {
				continue
			}
			attrs, _ := json.Marshal(e.Attributes)
			batch.Queue(`INSERT INTO contract_events(incarnation_id,block_month,height,tx_index,event_index,contract,event_type,attributes)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`, id, b.month, b.Height, index, j, contract, e.Type, attrs)
		}
	}
	complete := true
	for i, tx := range b.Transactions {
		if tx.Code == 0 {
			events(i, b.results[i].Events)
		}
		paths, ok := txwire.Paths(tx.Raw)
		if !ok {
			complete = false
		}
		for j, p := range paths {
			batch.Queue(`INSERT INTO message_paths(incarnation_id,block_month,height,tx_index,ordinal,path,grantees,type_url,sender,contract,proposal_id,body)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,NULLIF($9,''),NULLIF($10,''),NULLIF($11,''),NULLIF($12,''))`,
				id, b.month, b.Height, i, j, p.Indices, p.Grantees, p.TypeURL, p.Sender, p.ContractAddress, p.ProposalID, string(p.Body))
		}
	}
	events(-1, b.finalize)
	return complete
}

// IndexHistory replays a bounded chunk from the immutable archive. Locking
// blocks and marking them in the same transaction makes crash retries safe.
func (s *Store) IndexHistory(ctx context.Context, id int64, limit int) (int, error) {
	if limit < 1 || limit > 100 {
		return 0, errors.New("history batch must be between 1 and 100")
	}
	count := 0
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := lockPartitions(ctx, tx, true); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT height FROM blocks
 WHERE incarnation_id=$1 AND NOT history_indexed ORDER BY height DESC LIMIT $2 FOR UPDATE`, id, limit)
		if err != nil {
			return err
		}
		heights, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		if err != nil {
			return err
		}
		for _, h := range heights {
			var b preparedBlock
			b.Height = h
			var raw [][]byte
			if err := tx.QueryRow(ctx, `SELECT b.block_month,b.block_results,
 ARRAY(SELECT t.raw_tx FROM transactions t WHERE (t.incarnation_id,t.block_month,t.height)=(b.incarnation_id,b.block_month,b.height) ORDER BY t.tx_index)
 FROM blocks b WHERE b.incarnation_id=$1 AND b.height=$2`, id, h).Scan(&b.month, &b.Results, &raw); err != nil {
				return err
			}
			var result struct {
				Transactions []executionResult `json:"txs_results"`
				Finalize     []event           `json:"finalize_block_events"`
			}
			if err := json.Unmarshal(b.Results, &result); err != nil || len(raw) != len(result.Transactions) {
				return fmt.Errorf("invalid archived results at %d", h)
			}
			b.results, b.finalize = result.Transactions, result.Finalize
			for i, data := range raw {
				code := b.results[i].Code
				var failed uint32
				if code != "" && code != "0" {
					failed = 1
				}
				b.Transactions = append(b.Transactions, Transaction{Raw: data, Code: failed})
			}
			batch := new(pgx.Batch)
			complete := queueHistory(batch, id, b)
			batch.Queue(`UPDATE blocks SET history_indexed=true,messages_complete=$4 WHERE incarnation_id=$1 AND block_month=$2 AND height=$3`, id, b.month, h, complete)
			if err := tx.SendBatch(ctx, batch).Close(); err != nil {
				return fmt.Errorf("index block %d: %w", h, err)
			}
			count++
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return count, nil
}
