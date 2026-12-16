package gqlapi

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/PFC-Validator/pledge-streamer/appviews"
	graphql "github.com/graph-gophers/graphql-go"
)

const viewFields = `
 """A configured read at a sampled height. Omit height for the latest observation."""
 contractState(name:String!, height:Int):ContractState
 stateViewNames:[String!]!
`
const viewTypes = `
 type ContractState { name:String!, source:String!, height:Int!, blockHash:String!, blockTime:String!, data:String! }
`

type contractState struct {
	Name, Source, BlockHash, BlockTime string
	Height                             int32
	raw                                string
}

func (v *contractState) Data(ctx context.Context) (string, error) {
	return v.raw, chargeOutput(ctx, len(v.raw))
}

// LocalViews exposes only bounded cache reads. No archive, RPC or transactions.
func LocalViews(cache *appviews.Cache) (*graphql.Schema, error) {
	if cache == nil || cache.Plan == nil {
		return nil, errors.New("state views not configured")
	}
	return graphql.ParseSchema("schema { query: Query } type Query {"+tokenFields+viewFields+"}"+tokenTypes+viewTypes, &schemaRoot{&Root{views: cache}}, limits()...)
}
func (r *QueryResolver) StateViewNames() []string {
	names := []string{}
	if r.views != nil {
		for _, q := range r.views.Plan.Queries {
			names = append(names, q.Name)
		}
	}
	return names
}
func (r *QueryResolver) ContractState(ctx context.Context, a struct {
	Name   string
	Height *int32
}) (*contractState, error) {
	if a.Height != nil && *a.Height < 1 {
		return nil, errHeight
	}
	if len(a.Name) > 64 {
		return nil, errors.New("invalid view name")
	}
	for _, n := range r.StateViewNames() {
		if n == a.Name {
			return r.view(ctx, n, a.Height)
		}
	}
	return nil, nil
}
func (r *QueryResolver) view(ctx context.Context, name string, height *int32) (*contractState, error) {
	s := r.views.Latest()
	source := "embedded"
	if r.db != nil {
		source = "archive"
		var err error
		s, err = r.views.Plan.Archived(ctx, r.db, r.id, name, height)
		if err != nil {
			return nil, errArchive
		}
	}
	if s == nil || height != nil && s.Height != int64(*height) || s.Values[name] == nil {
		return nil, nil
	}
	if s.Height > 1<<31-1 {
		return nil, errHeight
	}
	return &contractState{Name: name, Source: source, Height: int32(s.Height), BlockHash: fmt.Sprintf("%X", s.Hash), BlockTime: s.Time.UTC().Format(time.RFC3339Nano), raw: string(s.Values[name])}, nil
}
