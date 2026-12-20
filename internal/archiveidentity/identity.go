// Package archiveidentity pins a private query or maintenance process to one
// configured lane. A slug identifies a database. Different rehearsal lanes
// can use the same chain ID, so a chain ID alone is never sufficient.
package archiveidentity

import (
	"encoding/hex"
	"errors"
	"flag"
	"math"
	"strings"

	"github.com/PFC-Validator/pledge-streamer/archivefeed"
	"github.com/PFC-Validator/pledge-streamer/internal/store"
)

// Bind requires an explicit verified anchor for every archive.
func Bind(fs *flag.FlagSet) *store.Lane {
	l := new(store.Lane)
	fs.StringVar(&l.Slug, "slug", "", "archive lane (defaults to chain ID)")
	fs.StringVar(&l.ChainID, "chain-id", "", "expected chain ID (defaults to phoenix-1 when slug is omitted)")
	fs.IntVar(&l.Incarnation, "incarnation", 1, "expected lane incarnation")
	fs.Int64Var(&l.AnchorHeight, "anchor-height", 0, "verified archive anchor height, paired with --anchor-hash")
	fs.StringVar(&l.AnchorHash, "anchor-hash", "", "verified archive anchor block ID in hex")
	return l
}

func Resolve(l store.Lane) (store.Lane, error) {
	if l.ChainID == "" && (l.Slug == "" || l.Slug == "phoenix-1") {
		l.ChainID = "phoenix-1"
	}
	if l.Slug == "" {
		l.Slug = l.ChainID
	}
	if !archivefeed.Allowed(l.Slug, l.ChainID) {
		return l, errors.New("expected matching --slug and --chain-id for phoenix-1, pledge-1, pledge-2, pledge-3 or verona (xion-mainnet-1)")
	}
	if l.Incarnation < 1 || l.Incarnation > math.MaxInt32 || l.AnchorHeight < 1 || l.AnchorHeight > math.MaxInt32 {
		return l, errors.New("expected a valid incarnation and verified archive anchor height")
	}
	hash, err := hex.DecodeString(l.AnchorHash)
	if err != nil || len(hash) != 32 || l.AnchorHash == strings.Repeat("0", 64) {
		return l, errors.New("expected a verified 32-byte archive anchor hash in hex")
	}
	l.AnchorHash = hex.EncodeToString(hash)
	return l, nil
}
