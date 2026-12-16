package gqlapi

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"time"

	"github.com/PFC-Validator/pledge-streamer/internal/tokenmeta"
	"github.com/jackc/pgx/v5/pgxpool"
)

const tokenFields = `
 """Exactly one of denom (full bank denom) or cw20 (contract address). Null for an unobserved asset."""
 tokenMetadata(denom:String, cw20:String): TokenMetadata
`
const tokenTypes = `
 type TokenMetadata {
   symbol:String
   name:String
   decimals:Int
   """The snapshot provider. Individual fields may come from different sources."""
   source:String!
   symbolSource:String
   nameSource:String
   decimalsSource:String
   """Observation height, not the token creation height."""
   height:Int!
   blockHash:String!
 }
`

type tokenResult struct {
	Symbol, Name, SymbolSource, NameSource, DecimalsSource *string
	Decimals                                               *int32
	Source, BlockHash                                      string
	Height                                                 int32
}

// Load once at startup. A lookup never issues a smart query or a remote call.
func loadTokens(ctx context.Context, db *pgxpool.Pool, id int64, path string) (map[tokenmeta.Key]*tokenResult, error) {
	if path == "" {
		return nil, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var s tokenmeta.Snapshot
	if err = tokenmeta.Decode(f, &s); err != nil {
		return nil, err
	}
	if err = s.Validate(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var matches bool
	err = db.QueryRow(ctx, `SELECT EXISTS (
 SELECT FROM incarnations i JOIN blocks b ON b.incarnation_id=i.id
 CROSS JOIN lane_details l
 WHERE i.id=$1 AND l.slug=$2 AND i.chain_id=$3 AND i.incarnation=$4
 AND b.height=$5 AND b.block_hash=decode($6,'hex'))`,
		id, s.Slug, s.ChainID, s.Incarnation, s.Height, s.Hash).Scan(&matches)
	if err != nil {
		return nil, err
	}
	if !matches {
		return nil, errors.New("token snapshot does not match an archived block and incarnation")
	}
	return tokenIndex(s), nil
}

func tokenIndex(s tokenmeta.Snapshot) map[tokenmeta.Key]*tokenResult {
	index := make(map[tokenmeta.Key]*tokenResult, len(s.Tokens))
	for _, v := range s.Tokens {
		index[v.Key] = &tokenResult{Symbol: v.Symbol, Name: v.Name, Decimals: v.Decimals, SymbolSource: v.SymbolSource, NameSource: v.NameSource, DecimalsSource: v.DecimalsSource, Source: "snapshot", Height: s.Height, BlockHash: s.Hash}
	}
	return index
}

func (r *QueryResolver) TokenMetadata(ctx context.Context, a struct{ Denom, CW20 *string }) (*tokenResult, error) {
	if (a.Denom == nil) == (a.CW20 == nil) {
		return nil, errors.New("supply exactly one of denom or cw20")
	}
	var key tokenmeta.Key
	if a.Denom != nil {
		key.Denom = *a.Denom
	} else {
		key.CW20 = *a.CW20
	}
	if !key.Valid() {
		return nil, errors.New("invalid exact token identifier")
	}
	if r.views != nil {
		for _, q := range r.views.Plan.Queries {
			if q.Token() != key {
				continue
			}
			v, err := r.view(ctx, q.Name, nil)
			if err != nil || v == nil {
				return nil, err
			}
			var e tokenmeta.Entry
			if json.Unmarshal([]byte(v.raw), &e) != nil || e.Key != key || !e.Valid() {
				return nil, errArchive
			}
			return &tokenResult{Symbol: e.Symbol, Name: e.Name, Decimals: e.Decimals, SymbolSource: e.SymbolSource, NameSource: e.NameSource, DecimalsSource: e.DecimalsSource, Source: v.Source, Height: v.Height, BlockHash: v.BlockHash}, nil
		}
	}
	return r.tokens[key], nil
}
