package gqlapi

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	graphql "github.com/graph-gophers/graphql-go"
)

type Message struct {
	Index                         int32
	TypeURL                       string
	Sender, ContractAddress, Body *string
}
type TransactionPage struct {
	Items []*Transaction
	Next  string
}
type TransactionArgs struct {
	Height, MinHeight, MaxHeight, Limit                               *int32
	Before, Address, Role, Sender, Contract, MessageType, From, Until *string
	Success                                                           *bool
}
type accountArgs struct {
	Address                             string
	Height, MinHeight, MaxHeight, Limit *int32
	Before, Role, From, Until           *string
	Success                             *bool
}

func (r *QueryResolver) AccountActivity(ctx context.Context, a accountArgs) (*TransactionPage, error) {
	return r.TransactionHistory(ctx, TransactionArgs{Address: &a.Address, Role: a.Role, Height: a.Height, MinHeight: a.MinHeight, MaxHeight: a.MaxHeight, Limit: a.Limit, Before: a.Before, Success: a.Success, From: a.From, Until: a.Until})
}
func (r *QueryResolver) Transaction(ctx context.Context, args struct{ Hash string }) (*Transaction, error) {
	hash, err := hex.DecodeString(args.Hash)
	if err != nil || len(hash) != 32 {
		return nil, errors.New("hash must be 64 hexadecimal characters")
	}
	one := int32(1)
	p, err := r.lookupTx(ctx, TransactionArgs{Limit: &one}, hash, "")
	if err != nil || len(p.Items) == 0 {
		return nil, err
	}
	return p.Items[0], nil
}
func (r *QueryResolver) Transactions(ctx context.Context, args TransactionArgs) ([]*Transaction, error) {
	p, err := r.lookupTx(ctx, args, nil, "")
	if err != nil {
		return nil, err
	}
	return p.Items, nil
}
func (r *QueryResolver) TransactionHistory(ctx context.Context, args TransactionArgs) (*TransactionPage, error) {
	return r.lookupTx(ctx, args, nil, "items.")
}

type txWhere struct {
	args  []any
	parts []string
}

func (w *txWhere) bind(v any) string {
	w.args = append(w.args, v)
	return fmt.Sprintf("$%d", len(w.args))
}
func (w *txWhere) add(expr string) { w.parts = append(w.parts, expr) }
func (a TransactionArgs) filter(id int64) (*txWhere, error) {
	w := &txWhere{args: []any{id}, parts: []string{"t.incarnation_id=$1"}}
	for _, p := range []*string{a.Address, a.Sender, a.Contract, a.MessageType, a.Before, a.From, a.Until} {
		if p != nil && (len(*p) > 512 || strings.TrimSpace(*p) == "" || strings.ContainsRune(*p, 0)) {
			return nil, errors.New("invalid transaction filter")
		}
	}
	if a.Role != nil {
		if a.Address == nil {
			return nil, errors.New("role requires address")
		}
		switch *a.Role {
		case "sender", "recipient", "spender", "fee_payer", "contract":
		default:
			return nil, errors.New("invalid role")
		}
		w.add(w.bind(*a.Role) + " = ANY(aa.roles)")
	}
	if a.Address != nil {
		w.add("aa.address=" + w.bind(*a.Address))
	}
	if a.Height != nil && (a.MinHeight != nil || a.MaxHeight != nil) || a.MinHeight != nil && a.MaxHeight != nil && *a.MinHeight > *a.MaxHeight {
		return nil, errors.New("invalid height range")
	}
	for _, f := range []struct {
		n  *int32
		op string
	}{{a.Height, "="}, {a.MinHeight, ">="}, {a.MaxHeight, "<="}} {
		if f.n != nil {
			if *f.n < 1 {
				return nil, errHeight
			}
			w.add("t.height" + f.op + w.bind(int64(*f.n)))
		}
	}
	var from time.Time
	for _, f := range []struct {
		v  *string
		op string
	}{{a.From, ">="}, {a.Until, "<"}} {
		if f.v == nil {
			continue
		}
		ts, err := time.Parse(time.RFC3339, *f.v)
		if err != nil || ts.UTC().Year() < 1 || ts.UTC().Year() > 9999 || ts.Nanosecond()%1000 != 0 || ts.IsZero() {
			return nil, errors.New("expected RFC3339 filter at microsecond precision")
		}
		month := ts.UTC()
		op := f.op
		if op == "<" {
			if !from.Before(ts) {
				return nil, errors.New("until must follow from")
			}
			month = month.Add(-time.Microsecond)
			op = "<="
		} else {
			from = ts
		}
		w.add("b.block_time" + f.op + w.bind(ts))
		w.add("t.block_month" + op + w.bind(month.Format("2006-01")+"-01") + "::date")
	}
	if a.Before != nil {
		h, i, _ := strings.Cut(*a.Before, ":")
		n, e := strconv.ParseInt(h, 10, 64)
		idx, err := strconv.ParseInt(i, 10, 32)
		if e != nil || err != nil || n < 1 || idx < 0 || fmt.Sprintf("%d:%d", n, idx) != *a.Before {
			return nil, errors.New("expected height:index cursor")
		}
		w.add("(t.height,t.tx_index)<(" + w.bind(n) + "," + w.bind(int32(idx)) + ")")
	}
	if a.Success != nil {
		if *a.Success {
			w.add("t.result_code=0")
		} else {
			w.add("t.result_code<>0")
		}
	}
	// In a multi-message transaction, a sender on one message must not
	// satisfy a contract or type restriction on an unrelated message.
	sender := a.Sender
	if a.Role != nil && *a.Role == "sender" && (a.Contract != nil || a.MessageType != nil) {
		if sender != nil && *sender != *a.Address {
			return nil, errors.New("conflicting sender and address")
		}
		sender = a.Address
	}
	contract := a.Contract
	if a.Role != nil && *a.Role == "contract" && (a.Sender != nil || a.MessageType != nil || contract != nil) {
		if contract != nil && *contract != *a.Address {
			return nil, errors.New("conflicting contract and address")
		}
		contract = a.Address
	}
	var predicates []string
	for _, f := range []struct {
		v   *string
		col string
	}{{sender, "sender"}, {contract, "contract_address"}, {a.MessageType, "type_url"}} {
		if f.v != nil {
			predicates = append(predicates, "m."+f.col+"="+w.bind(*f.v))
		}
	}
	if len(predicates) > 0 {
		w.add("EXISTS (SELECT 1 FROM messages m WHERE " + txKey + " AND " + strings.Join(predicates, " AND ") + ")")
	}
	return w, nil
}

const txKey = "(m.incarnation_id,m.block_month,m.height,m.tx_index)=(t.incarnation_id,t.block_month,t.height,t.tx_index)"

// Optional large columns are fetched together only when selected. Avoid one
// round trip per message, and keep raw transaction bytes out of summary reads.
func (r *QueryResolver) lookupTx(ctx context.Context, a TransactionArgs, hash []byte, prefix string) (*TransactionPage, error) {
	n, err := pageSize(a.Limit)
	if err != nil {
		return nil, err
	}
	w, err := a.filter(r.id)
	if err != nil {
		return nil, err
	}
	if hash != nil {
		w.add("t.tx_hash=" + w.bind(hash))
	}
	want := func(name string) bool { return graphql.HasSelectedField(ctx, prefix+name) }
	raw, result, messages, roles, account := "NULL::bytea", "NULL::text", "NULL::jsonb", "NULL::text[]", ""
	if a.Address != nil {
		account = " JOIN account_activity aa USING (incarnation_id,block_month,height,tx_index) "
		roles = "aa.roles"
	}
	if want("rawTx") {
		raw = "t.raw_tx"
	}
	if want("result") || want("veronaEvents") {
		result = "(b.block_results->'txs_results'->t.tx_index)::text"
	}
	if want("messages") {
		messages = `COALESCE((SELECT jsonb_agg(jsonb_build_object('Index',m.message_index,'TypeURL',m.type_url,'Sender',m.sender,'ContractAddress',m.contract_address,'Body',m.body::text) ORDER BY m.message_index) FROM messages m WHERE ` + txKey + `),'[]'::jsonb)`
	}
	query := `SELECT t.height,t.tx_index,upper(encode(t.tx_hash,'hex')),t.result_code::text,t.gas_wanted::text,t.gas_used::text,b.block_time,t.memo,` +
		raw + "," + result + "," + messages + "," + roles + `
 FROM transactions t JOIN blocks b USING(incarnation_id,block_month,height)` + account +
		" WHERE " + strings.Join(w.parts, " AND ") + " ORDER BY t.height DESC,t.tx_index DESC LIMIT " + w.bind(n+1)
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	rows, err := readPage(ctx, r.db, query, w.args...)
	if err != nil {
		return nil, errArchive
	}
	defer rows.Close()
	page := &TransactionPage{Items: make([]*Transaction, 0, n)}
	for rows.Next() {
		if err := chargeRead(ctx, rows); err != nil {
			return nil, err
		}
		if len(page.Items) == int(n) {
			page.Next = *page.Items[n-1].Cursor
			break
		}
		var t Transaction
		var ts time.Time
		var encoded, body []byte
		if rows.Scan(&t.Height, &t.Index, &t.Hash, &t.Code, &t.GasWanted, &t.GasUsed, &ts, &t.Memo, &encoded, &t.Result, &body, &t.Roles) != nil {
			return nil, errArchive
		}
		stamp, cursor := ts.UTC().Format(time.RFC3339Nano), fmt.Sprintf("%d:%d", t.Height, t.Index)
		t.BlockTime, t.Cursor = &stamp, &cursor
		if encoded != nil {
			raw := base64.StdEncoding.EncodeToString(encoded)
			t.RawTx = &raw
		}
		if body != nil {
			if json.Unmarshal(body, &t.Messages) != nil {
				return nil, errArchive
			}
		}
		page.Items = append(page.Items, &t)
	}
	if rows.Err() != nil {
		return nil, errArchive
	}
	return page, nil
}
