package votes

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"unicode"

	abci "github.com/cometbft/cometbft/abci/types"
	"github.com/cometbft/cometbft/crypto/ed25519"
	"github.com/cosmos/gogoproto/proto"
	"github.com/cosmos/gogoproto/types"
)

// Query is the local ABCI application query interface.
type Query interface {
	Query(context.Context, *abci.RequestQuery) (*abci.ResponseQuery, error)
}

type Name struct {
	Moniker  string `json:"moniker,omitempty"`
	Operator string `json:"operator,omitempty"`
}

// Names is keyed by uppercase hexadecimal consensus address.
type Names map[string]Name

// Wire projections of cosmos.staking.v1beta1.Query/Validators and the
// pagination messages. Do not pull a host's particular SDK into the adapter.
type validatorsRequest struct {
	Status     string       `protobuf:"bytes,1,opt,name=status,proto3"`
	Pagination *pageRequest `protobuf:"bytes,2,opt,name=pagination,proto3"`
}
type pageRequest struct {
	Key   []byte `protobuf:"bytes,1,opt,name=key,proto3"`
	Limit uint64 `protobuf:"varint,3,opt,name=limit,proto3"`
}

type validatorsResponse struct {
	Validators []*stakingValidator `protobuf:"bytes,1,rep,name=validators,proto3"`
	Pagination *pageResponse       `protobuf:"bytes,2,opt,name=pagination,proto3"`
}
type pageResponse struct {
	NextKey []byte `protobuf:"bytes,1,opt,name=next_key,proto3"`
}
type stakingValidator struct {
	Operator    string       `protobuf:"bytes,1,opt,name=operator_address,proto3"`
	Key         *types.Any   `protobuf:"bytes,2,opt,name=consensus_pubkey,proto3"`
	Description *description `protobuf:"bytes,7,opt,name=description,proto3"`
}
type description struct {
	Moniker string `protobuf:"bytes,1,opt,name=moniker,proto3"`
}

func (r *validatorsRequest) Reset()          { *r = validatorsRequest{} }
func (*validatorsRequest) ProtoMessage()     {}
func (r *validatorsRequest) String() string  { return proto.CompactTextString(r) }
func (r *validatorsResponse) Reset()         { *r = validatorsResponse{} }
func (*validatorsResponse) ProtoMessage()    {}
func (r *validatorsResponse) String() string { return proto.CompactTextString(r) }

// ReadNames reads a complete bonded validator directory at a single committed
// height. Only consensus keys identify validators. Peer IDs and names never do.
func ReadNames(ctx context.Context, app Query, height int64) (Names, error) {
	if app == nil || height < 1 {
		return nil, errors.New("staking query requires an application and a pinned height")
	}
	names := Names{}
	req := validatorsRequest{Status: "BOND_STATUS_BONDED", Pagination: &pageRequest{Limit: 128}}
	for page := 0; page < 8; page++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		b, err := proto.Marshal(&req)
		if err != nil {
			return nil, err
		}
		r, err := app.Query(ctx, &abci.RequestQuery{Path: "/cosmos.staking.v1beta1.Query/Validators", Height: height, Data: b})
		if err != nil || r == nil || r.Height != height || r.Code != 0 {
			return nil, errors.New("staking query unavailable")
		}
		var result validatorsResponse
		if err := proto.Unmarshal(r.Value, &result); err != nil {
			return nil, err
		}
		if len(result.Validators) > int(req.Pagination.Limit) {
			return nil, errors.New("oversized staking page")
		}
		for _, v := range result.Validators {
			k := v.Key
			// cosmos.crypto.ed25519.PubKey and google.protobuf.BytesValue
			// both encode a single bytes field numbered 1.
			var key types.BytesValue
			if k == nil || k.TypeUrl != "/cosmos.crypto.ed25519.PubKey" || key.Unmarshal(k.Value) != nil || len(key.Value) != ed25519.PubKeySize {
				continue
			}
			addr := strings.ToUpper(hex.EncodeToString(ed25519.PubKey(key.Value).Address()))
			if _, ok := names[addr]; ok {
				return nil, errors.New("duplicate consensus key")
			}
			name := Name{Operator: v.Operator}
			if v.Description != nil {
				label := strings.Map(func(r rune) rune {
					if unicode.IsControl(r) || unicode.Is(unicode.Bidi_Control, r) {
						return -1
					}
					return r
				}, v.Description.Moniker)
				name.Moniker = strings.TrimSpace(label)
			}
			names[addr] = name
		}
		if result.Pagination == nil || len(result.Pagination.NextKey) == 0 {
			return names, nil
		}
		req.Pagination.Key = result.Pagination.NextKey
	}
	return nil, errors.New("staking directory page limit")
}
