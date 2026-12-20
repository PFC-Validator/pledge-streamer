package gqlapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

const reportFields = `
 """Successful transfers in descending order. Direction can be in, out or self. Use RFC3339 [from, until) and inclusive heights. Pass next as before until empty. Default 50, maximum 200."""
 transfers(address: String!, direction: String, counterparty: String, denom: String,
   from: String, until: String, height: Int, minHeight: Int, maxHeight: Int,
   limit: Int, before: String): TransferPage!
 """Sum by denomination and UTC month (default) or counterparty. Choose direction in, out or self. Pass next as after until empty. Default 50, maximum 200."""
 transferTotals(address: String!, direction: String!, counterparty: String, denom: String,
   from: String, until: String, minHeight: Int, maxHeight: Int,
   groupBy: String, limit: Int, after: String): TransferTotalPage!
`

const cohortField = `
extend type Query {
 """Count senders by UTC month of first successful direct execution in retained history. The RFC3339 [from, until) window filters first calls."""
 contractCohorts(contract: String!, from: String, until: String, maxHeight: Int): ContractCohorts!
}
`

const reportTypes = `
type TransferPage { items: [Transfer!]!, next: String! }
type Transfer {
 height: Int!, txIndex: Int!, transferIndex: Int!, eventIndex: Int!,
 blockTime: String!, hash: String!, sender: String!, recipient: String!,
 denom: String!, amount: String!, direction: String!
}
type TransferTotalPage { items: [TransferTotal!]!, next: String! }
type TransferTotal {
 group: String!, denom: String!, amount: String!, transferCount: Int!,
 txCount: Int!, firstTime: String!, lastTime: String!
}
type ContractCohorts {
 contract: String!, scope: String!, uniqueSenders: Int!, cohorts: [ContractCohort!]!
}
type ContractCohort { month: String!, senders: Int! }
`

type Transfer struct {
	Height, TxIndex, TransferIndex, EventIndex                   int32
	BlockTime, Hash, Sender, Recipient, Denom, Amount, Direction string
}

type TransferTotal struct {
	Group, Denom, Amount   string
	TransferCount, TxCount int32
	FirstTime, LastTime    string
}

type ContractCohort struct {
	Month   string
	Senders int32
}

type ContractCohorts struct {
	Contract, Scope string
	UniqueSenders   int32
	Cohorts         []ContractCohort
}

type reportPage[T any] struct {
	Items []T
	Next  string
}

// All SQL fragments are fixed here. User values are always pgx parameters.
type reportFilter struct {
	where []string
	args  []any
	limit int32
}

func (f *reportFilter) bind(value any) string {
	f.args = append(f.args, value)
	return "$" + strconv.Itoa(len(f.args))
}
func (f *reportFilter) add(condition string) { f.where = append(f.where, condition) }
func (f *reportFilter) clause() string       { return " WHERE " + strings.Join(f.where, " AND ") }

func reportText(values ...*string) error {
	for _, v := range values {
		if v != nil && (len(*v) > 1024 || strings.TrimSpace(*v) == "" || !utf8.ValidString(*v) || strings.ContainsRune(*v, 0)) {
			return errors.New("invalid report parameter")
		}
	}
	return nil
}

func reportTimes(from, until *string) (time.Time, time.Time, error) {
	var start, end time.Time
	for i, v := range []*string{from, until} {
		if v == nil {
			continue
		}
		stamp, err := time.Parse(time.RFC3339, *v)
		stamp = stamp.UTC()
		if err != nil || stamp.IsZero() || stamp.Year() < 1 || stamp.Year() > 9999 || stamp.Nanosecond()%1000 != 0 {
			return start, end, errors.New("expected RFC3339 time with at most microsecond precision")
		}
		if i == 0 {
			start = stamp
		} else {
			end = stamp
		}
	}
	if !end.IsZero() && !start.Before(end) {
		return start, end, errors.New("from must precede until")
	}
	return start, end, nil
}

func transferFilter(id int64, filter transfersArgs) (*reportFilter, error) {
	if err := reportText(&filter.Address, filter.Direction, filter.Counterparty, filter.Denom, filter.From, filter.Until); err != nil {
		return nil, err
	}
	f := &reportFilter{limit: 50}
	if filter.Limit != nil {
		if *filter.Limit < 1 || *filter.Limit > 200 {
			return nil, errors.New("report limit must be 1–200")
		}
		f.limit = *filter.Limit
	}
	if filter.Height != nil && (filter.MinHeight != nil || filter.MaxHeight != nil) || filter.MinHeight != nil && filter.MaxHeight != nil && *filter.MinHeight > *filter.MaxHeight {
		return nil, errors.New("use one height or an ordered range")
	}
	f.add("x.incarnation_id=" + f.bind(id))
	for i, h := range []*int32{filter.Height, filter.MinHeight, filter.MaxHeight} {
		if h != nil {
			if *h < 1 {
				return nil, errHeight
			}
			f.add("x.height" + [...]string{"=", ">=", "<="}[i] + f.bind(*h))
		}
	}
	start, end, err := reportTimes(filter.From, filter.Until)
	if err != nil {
		return nil, err
	}
	// Match exact times and give PostgreSQL month bounds to prune partitions.
	if !start.IsZero() {
		f.add("b.block_time>=" + f.bind(start))
		f.add("x.block_month>=" + f.bind(start.Format("2006-01")+"-01") + "::date")
	}
	if !end.IsZero() {
		f.add("b.block_time<" + f.bind(end))
		f.add("x.block_month<=" + f.bind(end.Add(-time.Microsecond).Format("2006-01")+"-01") + "::date")
	}
	a := f.bind(filter.Address)
	switch {
	case filter.Direction == nil:
		f.add("(x.sender=" + a + " OR x.recipient=" + a + ")")
	case *filter.Direction == "in":
		f.add("x.recipient=" + a + " AND x.sender<>" + a)
	case *filter.Direction == "out":
		f.add("x.sender=" + a + " AND x.recipient<>" + a)
	case *filter.Direction == "self":
		f.add("x.sender=" + a + " AND x.recipient=" + a)
	default:
		return nil, errors.New("direction must be in, out or self")
	}
	if filter.Counterparty != nil {
		f.add("(CASE WHEN x.sender=" + a + " THEN x.recipient ELSE x.sender END)=" + f.bind(*filter.Counterparty))
	}
	if filter.Denom != nil {
		f.add("x.denom=" + f.bind(*filter.Denom))
	}
	return f, nil
}

func reportRows[T any](ctx context.Context, r *QueryResolver, f *reportFilter, sql string, scan pgx.RowToFunc[T]) ([]T, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if f.limit > 0 {
		sql += " LIMIT " + f.bind(f.limit+1)
	}
	rows, err := readPage(ctx, r.db, sql, f.args...)
	if err != nil {
		return nil, errArchive
	}
	items, err := pgx.CollectRows(rows, scanBudgeted(ctx, scan))
	if err != nil {
		return nil, errArchive
	}
	return items, nil
}

type transfersArgs struct {
	Address                                             string
	Direction, Counterparty, Denom, From, Until, Before *string
	Height, MinHeight, MaxHeight, Limit                 *int32
}

func (r *QueryResolver) Transfers(ctx context.Context, a transfersArgs) (*reportPage[Transfer], error) {
	f, err := transferFilter(r.id, a)
	if err != nil {
		return nil, err
	}
	if a.Before != nil {
		parts := strings.SplitN(*a.Before, ":", 4)
		if len(parts) != 3 || len(*a.Before) > 1024 {
			return nil, errors.New("invalid before cursor")
		}
		var keys []string
		for i, part := range parts {
			bits := 32
			if i == 0 {
				bits = 64
			}
			n, err := strconv.ParseInt(part, 10, bits)
			if err != nil || n < 0 || (n == 0 && i == 0) {
				return nil, errors.New("invalid before cursor")
			}
			keys = append(keys, f.bind(n))
		}
		f.add("(x.height,x.tx_index,x.transfer_index)<(" + strings.Join(keys, ",") + ")")
	}
	sql := `SELECT x.height,x.tx_index,x.transfer_index,x.event_index,b.block_time,upper(encode(t.tx_hash,'hex')),
    x.sender,x.recipient,x.denom,x.amount::text,
    CASE WHEN x.sender=x.recipient THEN 'self' WHEN x.sender=` + f.bind(a.Address) + ` THEN 'out' ELSE 'in' END
    FROM transfers x JOIN blocks b USING(incarnation_id,block_month,height)
    JOIN transactions t USING(incarnation_id,block_month,height,tx_index)` + f.clause() +
		" ORDER BY x.height DESC,x.tx_index DESC,x.transfer_index DESC"
	items, err := reportRows(ctx, r, f, sql, func(row pgx.CollectableRow) (Transfer, error) {
		var x Transfer
		var ts time.Time
		err := row.Scan(&x.Height, &x.TxIndex, &x.TransferIndex, &x.EventIndex, &ts, &x.Hash, &x.Sender, &x.Recipient, &x.Denom, &x.Amount, &x.Direction)
		x.BlockTime = ts.UTC().Format(time.RFC3339Nano)
		return x, err
	})
	if err != nil {
		return nil, err
	}
	p := &reportPage[Transfer]{Items: items}
	if len(items) > int(f.limit) {
		p.Items = items[:f.limit]
		last := p.Items[f.limit-1]
		p.Next = fmt.Sprintf("%d:%d:%d", last.Height, last.TxIndex, last.TransferIndex)
	}
	return p, nil
}

type totalsArgs struct {
	Address, Direction                               string
	Counterparty, Denom, From, Until, GroupBy, After *string
	MinHeight, MaxHeight, Limit                      *int32
}

func (r *QueryResolver) TransferTotals(ctx context.Context, a totalsArgs) (*reportPage[TransferTotal], error) {
	f, err := transferFilter(r.id, transfersArgs{
		Address: a.Address, Direction: &a.Direction, Counterparty: a.Counterparty, Denom: a.Denom,
		From: a.From, Until: a.Until, MinHeight: a.MinHeight, MaxHeight: a.MaxHeight, Limit: a.Limit,
	})
	if err != nil {
		return nil, err
	}
	group := "to_char(x.block_month,'YYYY-MM')"
	if a.GroupBy != nil {
		switch *a.GroupBy {
		case "month":
		case "counterparty":
			group = "x.recipient"
			if a.Direction == "in" {
				group = "x.sender"
			}
		default:
			return nil, errors.New("groupBy must be month or counterparty")
		}
	}
	if a.After != nil {
		if err := reportText(a.After); err != nil {
			return nil, err
		}
		data, err := base64.RawURLEncoding.DecodeString(*a.After)
		var tuple []string
		if err != nil || !utf8.Valid(data) || json.Unmarshal(data, &tuple) != nil || len(tuple) != 2 || reportText(&tuple[0], &tuple[1]) != nil {
			return nil, errors.New("invalid after cursor")
		}
		f.add("(" + group + ",x.denom)>(" + f.bind(tuple[0]) + "," + f.bind(tuple[1]) + ")")
	}
	sql := "SELECT " + group + `,x.denom,sum(x.amount)::text,count(*),count(DISTINCT (x.height,x.tx_index)),
    min(b.block_time),max(b.block_time) FROM transfers x JOIN blocks b USING(incarnation_id,block_month,height)` +
		f.clause() + " GROUP BY 1,2 ORDER BY 1,2"
	items, err := reportRows(ctx, r, f, sql, func(row pgx.CollectableRow) (TransferTotal, error) {
		var x TransferTotal
		var first, last time.Time
		err := row.Scan(&x.Group, &x.Denom, &x.Amount, &x.TransferCount, &x.TxCount, &first, &last)
		x.FirstTime = first.UTC().Format(time.RFC3339Nano)
		x.LastTime = last.UTC().Format(time.RFC3339Nano)
		return x, err
	})
	if err != nil {
		return nil, err
	}
	p := &reportPage[TransferTotal]{Items: items}
	if len(items) > int(f.limit) {
		p.Items = items[:f.limit]
		last := p.Items[f.limit-1]
		data, _ := json.Marshal([]string{last.Group, last.Denom})
		p.Next = base64.RawURLEncoding.EncodeToString(data)
	}
	return p, nil
}

type cohortsArgs struct {
	Contract                string
	From, Until, SenderKind *string
	MaxHeight               *int32
}

func (r *QueryResolver) ContractCohorts(ctx context.Context, a cohortsArgs) (*ContractCohorts, error) {
	if err := reportText(&a.Contract, a.From, a.Until, a.SenderKind); err != nil {
		return nil, err
	}
	start, end, err := reportTimes(a.From, a.Until)
	if err != nil {
		return nil, err
	}
	f := &reportFilter{}
	f.add("m.incarnation_id=" + f.bind(r.id))
	f.add("m.contract_address=" + f.bind(a.Contract))
	f.add("m.type_url='/cosmwasm.wasm.v1.MsgExecuteContract' AND m.sender IS NOT NULL AND t.result_code=0")
	if a.MaxHeight != nil {
		if *a.MaxHeight <= 0 {
			return nil, errHeight
		}
		f.add("m.height<=" + f.bind(*a.MaxHeight))
	}
	if a.SenderKind != nil {
		if r.module.senderPredicate == nil {
			return nil, errors.New("senderKind is unavailable for this chain")
		}
		predicate, err := r.module.senderPredicate(*a.SenderKind)
		if err != nil {
			return nil, err
		}
		f.add(predicate)
	}
	if !end.IsZero() {
		f.add("b.block_time<" + f.bind(end))
	}
	// Filter the lower bound after grouping to keep repeat senders out of later cohorts.
	sql := `WITH first_calls AS (
    SELECT m.sender,min(b.block_time) AS seen
    FROM messages m JOIN transactions t USING(incarnation_id,block_month,height,tx_index)
    JOIN blocks b USING(incarnation_id,block_month,height)` + f.clause() + ` GROUP BY m.sender)
    SELECT to_char(seen AT TIME ZONE 'UTC','YYYY-MM'),count(*) FROM first_calls`
	if !start.IsZero() {
		sql += " WHERE seen>=" + f.bind(start)
	}
	items, err := reportRows(ctx, r, f, sql+" GROUP BY 1 ORDER BY 1", pgx.RowToStructByPos[ContractCohort])
	if err != nil {
		return nil, err
	}
	result := &ContractCohorts{Contract: a.Contract, Scope: "first_successful_direct_execution_in_retained_history", Cohorts: items}
	for _, c := range items {
		if c.Senders > math.MaxInt32-result.UniqueSenders {
			return nil, errArchive
		}
		result.UniqueSenders += c.Senders
	}
	return result, nil
}
