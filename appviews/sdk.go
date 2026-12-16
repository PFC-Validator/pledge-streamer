package appviews

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/PFC-Validator/pledge-streamer/internal/tokenmeta"
	"google.golang.org/protobuf/encoding/protowire"
)

// SDKQuery is an in-process, height-pinned application request. The host
// must reject non-zero ABCI codes and report the actual response height.
type SDKQuery func(ctx context.Context, height int64, path string, data []byte) (value []byte, actualHeight int64, err error)

// SDKRead shares the same fixed protobuf requests, decoding and size limits
// between consensus adapters without linking a particular Cosmos SDK.
func SDKRead(call SDKQuery) Read {
	return func(ctx context.Context, h Head, q Request) (json.RawMessage, error) {
		query := func(path string, data []byte) ([]byte, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			value, actual, err := call(ctx, h.Height, path, data)
			if err != nil || actual != h.Height || len(value) > MaxResponse {
				return nil, errors.New("pinned application query unavailable")
			}
			var payload []byte
			found := false
			for len(value) > 0 {
				num, kind, n := protowire.ConsumeTag(value)
				if n < 0 || kind == protowire.StartGroupType {
					return nil, errors.New("invalid application reply")
				}
				value = value[n:]
				if num == 1 {
					if found || kind != protowire.BytesType {
						return nil, errors.New("invalid application reply")
					}
					payload, n = protowire.ConsumeBytes(value)
					found = true
				} else {
					n = protowire.ConsumeFieldValue(num, kind, value)
				}
				if n < 0 {
					return nil, errors.New("invalid application reply")
				}
				value = value[n:]
			}
			if !found {
				return nil, errors.New("invalid application reply")
			}
			return payload, nil
		}
		if q.Account != "" {
			data := protowire.AppendString([]byte{10}, q.Account)
			data = protowire.AppendString(append(data, 18), q.Denom)
			raw, err := query("/cosmos.bank.v1beta1.Query/Balance", data)
			if err != nil {
				return nil, err
			}
			var denom, amount string
			err = walkFields(raw, func(n protowire.Number, v []byte) error {
				switch n {
				case 1:
					denom = string(v)
				case 2:
					amount = string(v)
				}
				return nil
			})
			if err != nil || denom != q.Denom || amount == "" || len(amount) > 128 || strings.Trim(amount, "0123456789") != "" {
				return nil, errors.New("invalid bank balance")
			}
			return json.Marshal(map[string]string{"denom": denom, "amount": amount})
		}
		smart := func(ctx context.Context, addr, msg string, out any) error {
			data := protowire.AppendString([]byte{10}, addr)
			data = protowire.AppendString(append(data, 18), msg)
			raw, err := query("/cosmwasm.wasm.v1.Query/SmartContractState", data)
			if err != nil {
				return err
			}
			if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
				return errors.New("missing smart result")
			}
			return json.Unmarshal(raw, out)
		}
		if len(q.Msg) != 0 {
			var raw json.RawMessage
			err := smart(ctx, q.Contract, string(q.Msg), &raw)
			return raw, err
		}
		var b tokenmeta.Bank
		if q.Denom != "" {
			raw, err := query("/cosmos.bank.v1beta1.Query/DenomMetadata", protowire.AppendString([]byte{10}, q.Denom))
			if err != nil {
				return nil, err
			}
			b, err = bankMetadata(raw)
			if err != nil {
				return nil, err
			}
		}
		entry, err := tokenmeta.Resolve(ctx, q.Token(), q.Symbol, q.Contract, b, smart)
		if err != nil {
			return nil, err
		}
		if !entry.Valid() {
			return nil, errors.New("invalid token metadata")
		}
		return json.Marshal(entry)
	}
}

// Decode only the stable bank Metadata and DenomUnit fields. This adapter
// must not import any particular Cosmos SDK or wasmd distribution.
func bankMetadata(data []byte) (tokenmeta.Bank, error) {
	var b tokenmeta.Bank
	err := walkFields(data, func(n protowire.Number, v []byte) error {
		switch n {
		case 2:
			var unit tokenmeta.Unit
			var exponent int32
			unit.Exponent = &exponent // proto3 omits an explicitly zero integer
			err := walkFields(v, func(k protowire.Number, x []byte) error {
				switch k {
				case 1:
					unit.Denom = string(x)
				case 2:
					e, l := protowire.ConsumeVarint(x)
					if l < 0 || e > 255 {
						return errors.New("invalid bank exponent")
					}
					exponent = int32(e)
				}
				return nil
			})
			if err != nil {
				return err
			}
			b.Units = append(b.Units, unit)
		case 3:
			b.Base = string(v)
		case 4:
			b.Display = string(v)
		case 5:
			b.Name = string(v)
		case 6:
			b.Symbol = string(v)
		}
		return nil
	})
	return b, err
}
func walkFields(data []byte, fn func(protowire.Number, []byte) error) error {
	for len(data) > 0 {
		n, t, l := protowire.ConsumeTag(data)
		if l < 0 {
			return protowire.ParseError(l)
		}
		data = data[l:]
		var v []byte
		switch t {
		case protowire.BytesType:
			v, l = protowire.ConsumeBytes(data)
		case protowire.VarintType:
			_, l = protowire.ConsumeVarint(data)
			if l > 0 {
				v = data[:l]
			}
		default:
			return errors.New("unexpected bank field type")
		}
		if l < 0 {
			return protowire.ParseError(l)
		}
		if err := fn(n, v); err != nil {
			return err
		}
		data = data[l:]
	}
	return nil
}
