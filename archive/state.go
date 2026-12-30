package archive

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"

	"github.com/PFC-Validator/pledge-streamer/internal/store"
)

// StateRecord describes one store key and its post-commit value or deletion.
type StateRecord = store.StateRecord

// CaptureState journals a complete ordered set of writes for a committed height.
// Supply an empty non-nil slice for a captured height with no writes. Backfill
// uses the same checks as live ingestion and never advances the block cursor.
func (a *Archive) CaptureState(ctx context.Context, height int64, blockHash, appHash []byte, profile string, changes []StateRecord) error {
	return a.db.WriteState(ctx, a.id, height, blockHash, appHash, profile, changes, false)
}

// SeedState records selected keys from a trusted post-commit snapshot. Only
// supply keys for stores tracked by this profile on every subsequent block.
// Use Delete for a verified absent key. Unlisted keys stay unknown.
func (a *Archive) SeedState(ctx context.Context, height int64, blockHash, appHash []byte, profile string, keys []StateRecord) error {
	return a.db.WriteState(ctx, a.id, height, blockHash, appHash, profile, keys, true)
}

// HasCapture confirms the exact batch against both archived identities.
// An HTTP response alone cannot acknowledge a local journal file.
func (a *Archive) HasCapture(ctx context.Context, h int64, hash, root []byte, profile string, changes json.RawMessage) (bool, error) {
	var ok bool
	err := a.Pool().QueryRow(ctx, `SELECT EXISTS(
 SELECT 1 FROM readnode_changes c JOIN blocks b USING (incarnation_id,height,block_hash)
 WHERE c.incarnation_id=$1 AND c.height=$2 AND c.block_hash=$3 AND c.profile=$4
 AND c.changes=$5::jsonb AND b.block_results->>'app_hash' IN ($6,$7))`,
		a.ID(), h, hash, profile, changes, base64.StdEncoding.EncodeToString(root), fmt.Sprintf("%X", root)).Scan(&ok)
	return ok, err
}
