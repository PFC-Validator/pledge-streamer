package archive

import (
	"context"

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
