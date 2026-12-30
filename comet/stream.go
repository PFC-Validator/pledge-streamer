package comet

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"
)

// Cursor identifies the last block the consumer durably accepted.
// An empty cursor starts at the first event from a checkpoint-verified node.
type Cursor struct {
	Height int64
	Hash   string
	Time   time.Time
}

// CheckNext rejects reordered blocks, gaps and implausible timestamps.
func (last Cursor) CheckNext(b Block, received time.Time, source string) error {
	if b.Height < 1 || b.Time.IsZero() || b.Time.After(received.Add(5*time.Second)) {
		return fmt.Errorf("invalid block time or height at %d", b.Height)
	}
	if last.Height > 0 && (b.Height != last.Height+1 || b.ParentHash != last.Hash || b.Time.Before(last.Time)) {
		return fmt.Errorf("discontinuity at %d", b.Height)
	}
	// Stream events are validated during decoding. A retained pair is
	// fetched independently, so its application root needs a separate check.
	if source == "stream" {
		return nil
	}
	if source != "fill" {
		return errors.New("unknown block source")
	}

	var result struct {
		AppHash string `json:"app_hash"`
	}
	if err := json.Unmarshal(b.Results, &result); err != nil {
		return err
	}
	if !validRoot(result.AppHash) {
		return fmt.Errorf("missing application root at %d", b.Height)
	}
	return nil
}

// Stream consumes complete NewBlock events from the configured RPC nodes.
// Only these nodes can supply missing pairs. Duplicates do not reset the
// progress deadline. A consumer error stops delivery before advancing.
func (c *Client) Stream(ctx context.Context, last Cursor, emit func(context.Context, Block, time.Time, string) error) error {
	if emit == nil {
		return errors.New("missing block consumer")
	}
	return c.watch(ctx, 40*time.Second, func(value json.RawMessage, at time.Time) (bool, error) {
		b, err := DecodeEvent(c.chainID, value)
		if err != nil {
			return false, err
		}
		return last.accept(ctx, b, at, c.Block, emit)
	})
}

func (last *Cursor) accept(ctx context.Context, b Block, at time.Time, fetch func(context.Context, int64) (Block, error), emit func(context.Context, Block, time.Time, string) error) (bool, error) {
	if b.Height == last.Height && b.Hash == last.Hash {
		return false, nil
	}
	if b.Height <= last.Height || b.Time.After(at.Add(5*time.Second)) {
		return false, errors.New("stale, conflicting or future stream block")
	}
	deliver := func(block Block, received time.Time, source string) error {
		if err := last.CheckNext(block, received, source); err != nil {
			return err
		}
		if err := emit(ctx, block, received, source); err != nil {
			return err
		}
		*last = Cursor{Height: block.Height, Hash: block.Hash, Time: block.Time}
		return nil
	}
	for last.Height > 0 && last.Height+1 < b.Height {
		next, err := fetch(ctx, last.Height+1)
		if err != nil {
			return false, err
		}
		if err := deliver(next, time.Now().UTC(), "fill"); err != nil {
			return false, err
		}
	}
	if err := deliver(b, at, "stream"); err != nil {
		return false, err
	}
	return true, nil
}

// DecodeEvent translates the ABCI++ event into the same result shape used
// by Block. Older hosts without finalize results must use retained pairs.
func DecodeEvent(chain string, value json.RawMessage) (Block, error) {
	var event struct {
		Block   struct{ Header struct{ Height integer } }
		Results map[string]json.RawMessage `json:"result_finalize_block"`
	}
	if err := json.Unmarshal(value, &event); err != nil {
		return Block{}, err
	}
	h := int64(event.Block.Header.Height)
	results := event.Results
	if h < 1 || results == nil {
		return Block{}, errors.New("incomplete block event")
	}
	var appHash string
	if err := json.Unmarshal(results["app_hash"], &appHash); err != nil || !validRoot(appHash) {
		return Block{}, errors.New("invalid finalize application root")
	}
	results["height"], _ = json.Marshal(strconv.FormatInt(h, 10))
	for from, to := range map[string]string{"tx_results": "txs_results", "events": "finalize_block_events"} {
		if _, exists := results[to]; exists {
			return Block{}, errors.New("ambiguous block results")
		}
		raw := results[from]
		delete(results, from)
		if len(raw) == 0 || string(raw) == "null" {
			raw = json.RawMessage("[]")
		}
		results[to] = raw
	}
	raw, err := json.Marshal(results)
	if err != nil {
		return Block{}, err
	}
	return DecodeBlock(chain, h, value, raw)
}

func validRoot(value string) bool {
	root, err := base64.StdEncoding.Strict().DecodeString(value)
	return err == nil && len(root) == 32
}
