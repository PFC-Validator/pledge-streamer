package gqlapi

import (
	"context"

	"github.com/PFC-Validator/pledge-streamer/internal/tla"
)

// Keep the public Go models and live subscriptions independent of the archive
// query budget. GraphQL uses these methods in preference to the embedded fields,
// so aliases of a large leaf are counted even when the row was fetched once.
type schemaRoot struct{ *Root }
type archiveQuery struct{ *QueryResolver }

func (r *schemaRoot) Query() *archiveQuery { return &archiveQuery{r.Root.Query()} }

type liquidity struct{ tla.View }

func (q *archiveQuery) TlaLiquidity() *liquidity {
	view := q.QueryResolver.TlaLiquidity()
	if view == nil {
		return nil
	}
	return &liquidity{*view}
}

func (v liquidity) ThenNow(ctx context.Context) (string, error) {
	return v.View.ThenNow, chargeOutput(ctx, len(v.View.ThenNow))
}
func (v liquidity) Current(ctx context.Context) (*string, error) {
	return textField(ctx, v.View.Current)
}
func (v liquidity) Earning(ctx context.Context) (*string, error) {
	return textField(ctx, v.View.Earning)
}
func (v liquidity) Estimates(ctx context.Context) (*string, error) {
	return textField(ctx, v.View.Estimates)
}

type blockResult struct{ Block }

func (q *archiveQuery) Block(ctx context.Context, args struct{ Height *int32 }) (*blockResult, error) {
	b, err := q.QueryResolver.Block(ctx, args)
	if err != nil || b == nil {
		return nil, err
	}
	return &blockResult{*b}, nil
}
func (q *archiveQuery) Blocks(ctx context.Context, args struct{ Limit, Before *int32 }) ([]blockResult, error) {
	blocks, err := q.QueryResolver.Blocks(ctx, args)
	out := make([]blockResult, len(blocks))
	for i, b := range blocks {
		out[i] = blockResult{*b}
	}
	return out, err
}
func (b blockResult) Header(ctx context.Context) (*string, error) {
	return textField(ctx, b.Block.Header)
}
func (b blockResult) LastCommit(ctx context.Context) (*string, error) {
	return textField(ctx, b.Block.LastCommit)
}
func (b blockResult) BlockResults(ctx context.Context) (*string, error) {
	return textField(ctx, b.Block.BlockResults)
}
func (b blockResult) Txs(ctx context.Context) (*[]string, error) {
	if b.Block.Txs == nil {
		return nil, nil
	}
	_, err := stringList(ctx, *b.Block.Txs)
	return b.Block.Txs, err
}

type transactionResult struct{ Transaction }
type messageResult struct{ Message }
type transactionResults struct {
	Items []transactionResult
	Next  string
}

func (q *archiveQuery) Transaction(ctx context.Context, args struct{ Hash string }) (*transactionResult, error) {
	t, err := q.QueryResolver.Transaction(ctx, args)
	if err != nil || t == nil {
		return nil, err
	}
	return &transactionResult{*t}, nil
}
func transactionItems(items []*Transaction) []transactionResult {
	out := make([]transactionResult, len(items))
	for i, t := range items {
		out[i] = transactionResult{*t}
	}
	return out
}
func (q *archiveQuery) Transactions(ctx context.Context, a TransactionArgs) ([]transactionResult, error) {
	items, err := q.QueryResolver.Transactions(ctx, a)
	return transactionItems(items), err
}
func transactionPageResult(p *TransactionPage, err error) (*transactionResults, error) {
	if err != nil {
		return nil, err
	}
	return &transactionResults{transactionItems(p.Items), p.Next}, nil
}
func (q *archiveQuery) TransactionHistory(ctx context.Context, a TransactionArgs) (*transactionResults, error) {
	return transactionPageResult(q.QueryResolver.TransactionHistory(ctx, a))
}
func (q *archiveQuery) AccountActivity(ctx context.Context, a accountArgs) (*transactionResults, error) {
	return transactionPageResult(q.QueryResolver.AccountActivity(ctx, a))
}
func (t transactionResult) Memo(ctx context.Context) (*string, error) {
	return textField(ctx, t.Transaction.Memo)
}
func (t transactionResult) RawTx(ctx context.Context) (*string, error) {
	return textField(ctx, t.Transaction.RawTx)
}
func (t transactionResult) Result(ctx context.Context) (*string, error) {
	return textField(ctx, t.Transaction.Result)
}
func (t transactionResult) Messages(ctx context.Context) (*[]messageResult, error) {
	if t.Transaction.Messages == nil {
		return nil, nil
	}
	messages := *t.Transaction.Messages
	if err := chargeOutput(ctx, 64*len(messages)); err != nil {
		return nil, err
	}
	out := make([]messageResult, len(messages))
	for i, m := range messages {
		out[i] = messageResult{m}
	}
	return &out, nil
}
func (m messageResult) Body(ctx context.Context) (*string, error) {
	return textField(ctx, m.Message.Body)
}

type eventResult struct{ ContractEvent }
type attributeResult struct{ Attribute }

func (q *archiveQuery) ContractEvents(ctx context.Context, a struct {
	Height   int32
	Contract *string
}) ([]eventResult, error) {
	items, err := q.QueryResolver.ContractEvents(ctx, a)
	out := make([]eventResult, len(items))
	for i, e := range items {
		out[i] = eventResult{*e}
	}
	return out, err
}
func (e eventResult) Contract(ctx context.Context) (string, error) {
	return e.ContractEvent.Contract, chargeOutput(ctx, len(e.ContractEvent.Contract))
}
func (e eventResult) Type(ctx context.Context) (string, error) {
	return e.ContractEvent.Type, chargeOutput(ctx, len(e.ContractEvent.Type))
}
func (e eventResult) Attributes(ctx context.Context) ([]attributeResult, error) {
	attrs := e.ContractEvent.Attributes
	if err := chargeOutput(ctx, 32*len(attrs)); err != nil {
		return nil, err
	}
	out := make([]attributeResult, len(attrs))
	for i, a := range attrs {
		out[i] = attributeResult{a}
	}
	return out, nil
}
func (a attributeResult) Key(ctx context.Context) (string, error) {
	return a.Attribute.Key, chargeOutput(ctx, len(a.Attribute.Key))
}
func (a attributeResult) Value(ctx context.Context) (string, error) {
	return a.Attribute.Value, chargeOutput(ctx, len(a.Attribute.Value))
}
