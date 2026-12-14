package gqlapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

const historyFields = `
 "Inclusive block range. Complete requires every height to be indexed, even heights with no matching events."
 contractEventHistory(contract:String!, minHeight:Int!, maxHeight:Int!, type:String, attributes:[EventMatch!], limit:Int, before:String): ContractEventPage!
 "Top-level and authz-dispatched messages. Success is the transaction outcome. Path indices start at zero."
 messageHistory(minHeight:Int!, maxHeight:Int!, typeUrl:String, sender:String, grantee:String, contract:String, proposalId:String, nested:Boolean, success:Boolean, limit:Int, before:String): MessageHistoryPage!
 "Captured heights only. Each interval is continuous for the named profile."
 stateCoverage(minHeight:Int!, maxHeight:Int!, profile:String, limit:Int, before:String): StateCoveragePage!
 "Ordered writes to a selected store. Key and value use standard padded base64."
 stateChanges(profile:String!, store:String!, minHeight:Int!, maxHeight:Int!, key:String, limit:Int, before:String): StateChangePage!
 "Resolve the last observed write only when every subsequent height was captured for this profile."
 stateAt(profile:String!, store:String!, key:String!, height:Int!): HistoricalState!
`
const historyTypes = `
input EventMatch { key:String!, value:String! }
type ContractEventPage { complete:Boolean!, items:[ContractEvent!]!, next:String! }
type MessageHistoryPage { complete:Boolean!, items:[HistoricalMessage!]!, next:String! }
type HistoricalMessage {
 height:Int!, txHash:String!, txIndex:Int!, ordinal:Int!, path:[Int!]!, grantees:[String!]!,
 typeUrl:String!, sender:String, contract:String, proposalId:String, body:String, success:Boolean!
}
type StateCoveragePage { items:[StateRange!]!, next:String! }
type StateRange { profile:String!, startHeight:Int!, endHeight:Int! }
type StateChangePage { complete:Boolean!, items:[StateChange!]!, next:String! }
type StateChange { height:Int!, blockHash:String!, index:Int!, store:String!, key:String!, value:String, deleted:Boolean! }
type HistoricalState { height:Int!, blockHash:String, status:String!, observedHeight:Int, value:String }
`

type historyPage[T any] struct {
	Complete bool
	Items    []T
	Next     string
}
type historicalMessage struct {
	Height, TxIndex, Ordinal     int32
	TxHash, TypeURL              string
	Path                         []int32
	Grantees                     []string
	Sender, Contract, ProposalID *string
	body                         *string
	Success                      bool
}

func (m historicalMessage) Body(ctx context.Context) (*string, error) { return textField(ctx, m.body) }

type eventMatch struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

func historyFilter(id int64, lo, hi int32, limit *int32) (reportFilter, error) {
	f := reportFilter{args: []any{id, lo, hi}}
	if lo < 1 || hi < lo {
		return f, errors.New("expected a positive inclusive height range")
	}
	n, err := pageSize(limit)
	if err != nil {
		return f, err
	}
	f.limit = n
	f.add("x.incarnation_id=$1 AND x.height BETWEEN $2 AND $3")
	return f, nil
}

func position(h, i, j int32) string { return fmt.Sprintf("%d:%d:%d", h, i, j) }
func (f *reportFilter) seek(raw *string, index string) error {
	if raw == nil {
		return nil
	}
	var h, i, j int32
	_, err := fmt.Sscanf(*raw, "%d:%d:%d", &h, &i, &j)
	if err != nil || h < f.args[1].(int32) || h > f.args[2].(int32) || i < -1 || j < 0 || position(h, i, j) != *raw ||
		(index == "ordinal" && i < 0) || (index == "idx" && i != 0) {
		return errors.New("invalid history cursor")
	}
	if index == "idx" {
		f.add("(x.height,c.idx)<(" + f.bind(h) + "," + f.bind(j) + ")")
	} else {
		f.add("(x.height,x.tx_index,x." + index + ")<(" + f.bind(h) + "," + f.bind(i) + "," + f.bind(j) + ")")
	}
	return nil
}

// Coverage and rows must share one snapshot during concurrent backfills and
// monthly partition expiry. An empty result can still be incomplete.
func historyQuery[T any](ctx context.Context, r *QueryResolver, f reportFilter, selectSQL, order, complete string, coverageArgs []any, scan func(pgx.CollectableRow) (T, error), cursor func(T) string) (historyPage[T], error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	out := historyPage[T]{}
	err := pgx.BeginTxFunc(ctx, r.db, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, complete, coverageArgs...).Scan(&out.Complete); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, selectSQL+f.clause()+" ORDER BY "+order+" LIMIT "+f.bind(f.limit+1), f.args...)
		if err != nil {
			return err
		}
		out.Items, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (T, error) {
			if err := chargeRead(ctx, row); err != nil {
				var zero T
				return zero, err
			}
			return scan(row)
		})
		if err == nil && len(out.Items) > int(f.limit) {
			out.Items = out.Items[:f.limit]
			out.Next = cursor(out.Items[f.limit-1])
		}
		return err
	})
	if err != nil {
		return historyPage[T]{}, errArchive
	}
	return out, nil
}

const eventsComplete = `SELECT EXISTS (SELECT FROM coverage_ranges WHERE incarnation_id=$1 AND start_height<=$2 AND end_height>=$3)
 AND NOT EXISTS (SELECT FROM blocks WHERE incarnation_id=$1 AND height BETWEEN $2 AND $3 AND NOT history_indexed)`
const messagesComplete = eventsComplete + ` AND NOT EXISTS (SELECT FROM blocks WHERE incarnation_id=$1 AND height BETWEEN $2 AND $3 AND NOT messages_complete)`
const txJoin = ` transactions t ON (t.incarnation_id,t.block_month,t.height,t.tx_index)=(x.incarnation_id,x.block_month,x.height,x.tx_index) `

func (r *QueryResolver) ContractEventHistory(ctx context.Context, a struct {
	Contract             string
	MinHeight, MaxHeight int32
	Type, Before         *string
	Attributes           *[]eventMatch
	Limit                *int32
}) (historyPage[eventResult], error) {
	var zero historyPage[eventResult]
	f, err := historyFilter(r.id, a.MinHeight, a.MaxHeight, a.Limit)
	if err != nil {
		return zero, err
	}
	if err = f.seek(a.Before, "event_index"); err != nil {
		return zero, err
	}
	if err = reportText(&a.Contract, a.Type); err != nil {
		return zero, err
	}
	f.add("x.contract=" + f.bind(a.Contract))
	if a.Type != nil {
		f.add("x.event_type=" + f.bind(*a.Type))
	}
	if a.Attributes != nil {
		if len(*a.Attributes) > 16 {
			return zero, errors.New("at most 16 event filters")
		}
		for _, pair := range *a.Attributes {
			if err = reportText(&pair.Key, &pair.Value); err != nil {
				return zero, err
			}
		}
		attrs, _ := json.Marshal(*a.Attributes)
		f.add("x.attributes @> " + f.bind(attrs) + "::jsonb")
	}
	return historyQuery(ctx, r, f, `SELECT x.height,coalesce(upper(encode(t.tx_hash,'hex')),''),x.tx_index,x.event_index,x.event_type,x.contract,x.attributes FROM contract_events x LEFT JOIN`+txJoin, "x.height DESC,x.tx_index DESC,x.event_index DESC", eventsComplete, f.args[:3], func(row pgx.CollectableRow) (eventResult, error) {
		var e ContractEvent
		err := row.Scan(&e.Height, &e.TxHash, &e.TxIndex, &e.EventIndex, &e.Type, &e.Contract, &e.Attributes)
		return eventResult{e}, err
	}, func(e eventResult) string { return position(e.Height, e.TxIndex, e.EventIndex) })
}

func (r *QueryResolver) MessageHistory(ctx context.Context, a struct {
	MinHeight, MaxHeight                                   int32
	TypeURL, Sender, Grantee, Contract, ProposalID, Before *string
	Nested, Success                                        *bool
	Limit                                                  *int32
}) (historyPage[historicalMessage], error) {
	var zero historyPage[historicalMessage]
	f, err := historyFilter(r.id, a.MinHeight, a.MaxHeight, a.Limit)
	if err != nil {
		return zero, err
	}
	if err = f.seek(a.Before, "ordinal"); err != nil {
		return zero, err
	}
	if err = reportText(a.TypeURL, a.Sender, a.Grantee, a.Contract, a.ProposalID); err != nil {
		return zero, err
	}
	if a.ProposalID != nil && !proposalNumber(*a.ProposalID) {
		return zero, errors.New("invalid proposal ID")
	}
	for _, field := range []struct {
		column string
		value  *string
	}{{"sender", a.Sender}, {"contract", a.Contract}, {"type_url", a.TypeURL}, {"proposal_id", a.ProposalID}} {
		if field.value != nil {
			f.add("x." + field.column + "=" + f.bind(*field.value))
		}
	}
	if a.Grantee != nil {
		f.add("x.grantees @> " + f.bind([]string{*a.Grantee}) + "::text[]")
	}
	if a.Nested != nil {
		f.add("(cardinality(x.path)>1)=" + f.bind(*a.Nested))
	}
	if a.Success != nil {
		f.add("(t.result_code=0)=" + f.bind(*a.Success))
	}
	return historyQuery(ctx, r, f, `SELECT x.height,upper(encode(t.tx_hash,'hex')),x.tx_index,x.ordinal,x.path,x.grantees,x.type_url,x.sender,x.contract,x.proposal_id,x.body,t.result_code=0 FROM message_paths x JOIN`+txJoin, "x.height DESC,x.tx_index DESC,x.ordinal DESC", messagesComplete, f.args[:3], func(row pgx.CollectableRow) (historicalMessage, error) {
		var x historicalMessage
		err := row.Scan(&x.Height, &x.TxHash, &x.TxIndex, &x.Ordinal, &x.Path, &x.Grantees, &x.TypeURL, &x.Sender, &x.Contract, &x.ProposalID, &x.body, &x.Success)
		return x, err
	}, func(m historicalMessage) string { return position(m.Height, m.TxIndex, m.Ordinal) })
}
