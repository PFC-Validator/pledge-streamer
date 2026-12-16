package votes

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	abci "github.com/cometbft/cometbft/abci/types"
	"google.golang.org/protobuf/encoding/protowire"
)

type nameQuery func(*abci.RequestQuery) (*abci.ResponseQuery, error)

func (q nameQuery) Query(_ context.Context, r *abci.RequestQuery) (*abci.ResponseQuery, error) {
	return q(r)
}

func nameField(number protowire.Number, value []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(nil, number, protowire.BytesType), value)
}

// Build the SDK wire payload independently of the reader's projection.
func nameEntry(k byte, keyType string, size int) []byte {
	key := nameField(1, bytes.Repeat([]byte{k}, size))
	pk := append(nameField(1, []byte(keyType)), nameField(2, key)...)
	v := append(nameField(1, []byte(fmt.Sprint(k))), nameField(2, pk)...)
	v = append(v, 0x20, 3) // bonded
	v = append(v, nameField(7, nameField(1, []byte(" PFC\u202e\n ")))...)
	return nameField(1, v)
}

const keyURL = "/cosmos.crypto.ed25519.PubKey"

func TestReadNames(t *testing.T) {
	for _, wrongHeight := range []bool{false, true} {
		page := 0
		app := nameQuery(func(r *abci.RequestQuery) (*abci.ResponseQuery, error) {
			var pagination []byte
			if page == 1 {
				pagination = nameField(1, []byte{42})
			}
			pagination = append(pagination, 0x18, 0x80, 0x01) // limit 128
			want := append(nameField(1, []byte("BOND_STATUS_BONDED")), nameField(2, pagination)...)
			if !bytes.Equal(want, r.Data) || r.Height != 34 || r.Path != "/cosmos.staking.v1beta1.Query/Validators" {
				t.Fatalf("bad staking request: %v", r)
			}
			data := nameEntry(byte(page), keyURL, 32)
			data = append(data, nameEntry(2, keyURL, 1)...)
			data = append(data, nameEntry(3, "/other", 32)...)
			data = append(data, nameField(1, nil)...)
			height := r.Height
			if page == 0 {
				data = append(data, nameField(2, nameField(1, []byte{42}))...)
			} else if wrongHeight {
				height++
			}
			page++
			return &abci.ResponseQuery{Height: height, Value: data}, nil
		})
		names, err := ReadNames(t.Context(), app, 34)
		if page != 2 {
			t.Fatalf("expected 2 pages, got %d: %v", page, err)
		}
		if wrongHeight {
			if err == nil || names != nil {
				t.Fatal("accepted mixed-height names")
			}
		} else if err != nil || len(names) != 2 || names["66687AADF862BD776C8FC18B8E9F8E2008971485"] != (Name{Moniker: "PFC", Operator: "0"}) || names["72CD6E8422C407FB6D098690F1130B7DED7EC2F7"] != (Name{Moniker: "PFC", Operator: "1"}) {
			t.Fatal(names, err)
		}
	}
}

func TestReadNamesRejectsPartialDirectory(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply *abci.ResponseQuery
		pages int
	}{
		{"unavailable", nil, 1},
		{"failed", &abci.ResponseQuery{Height: 34, Code: 1}, 1},
		{"malformed", &abci.ResponseQuery{Height: 34, Value: []byte{0x0a, 3, 1}}, 1},
		{"duplicate", &abci.ResponseQuery{Height: 34, Value: bytes.Repeat(nameEntry(0, keyURL, 32), 2)}, 1},
		{"too many pages", &abci.ResponseQuery{Height: 34, Value: nameField(2, nameField(1, []byte{1}))}, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pages := 0
			app := nameQuery(func(*abci.RequestQuery) (*abci.ResponseQuery, error) { pages++; return tc.reply, nil })
			if names, err := ReadNames(t.Context(), app, 34); err == nil || names != nil || pages != tc.pages {
				t.Fatal(names, err, pages)
			}
		})
	}
}
