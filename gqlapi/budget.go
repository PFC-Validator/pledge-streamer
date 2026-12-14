package gqlapi

import (
	"context"
	"errors"
	"sync/atomic"

	graphql "github.com/graph-gophers/graphql-go"
	gqlerrors "github.com/graph-gophers/graphql-go/errors"
	"github.com/graph-gophers/graphql-go/introspection"
	"github.com/graph-gophers/graphql-go/trace/noop"
	"github.com/jackc/pgx/v5"
)

// The selection count limits document size, not work across sibling aliases.
// Charge rows before decoding them and charge large output fields each time
// GraphQL resolves them, even when multiple aliases share the same row.
const (
	maxQueryFields  = 16
	maxEventObjects = 32 << 10
	maxReadBytes    = 16 << 20
	maxOutputBytes  = 16 << 20
)

var errBudget = errors.New("query budget exceeded, reduce the page size or select fewer fields")

type budgetKey struct{}
type queryBudget struct {
	fields, read, output, eventObjects atomic.Int64
	cancel                             context.CancelCauseFunc
}

func withBudget(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(ctx)
	return context.WithValue(ctx, budgetKey{}, &queryBudget{cancel: cancel}), func() { cancel(nil) }
}

func budget(ctx context.Context) *queryBudget {
	b, _ := ctx.Value(budgetKey{}).(*queryBudget)
	return b
}

type budgetTracer struct{ noop.Tracer }

// TraceQuery runs for Schema.Exec. Schema.Subscribe also accepts ordinary
// queries and skips this hook, so the WebSocket transport installs its own.
func (budgetTracer) TraceQuery(ctx context.Context, _, _ string, _ map[string]any, _ map[string]*introspection.Type) (context.Context, func([]*gqlerrors.QueryError)) {
	if budget(ctx) != nil {
		return ctx, func([]*gqlerrors.QueryError) {}
	}
	ctx, cancel := withBudget(ctx)
	return ctx, func([]*gqlerrors.QueryError) { cancel() }
}

func (budgetTracer) TraceField(ctx context.Context, _ string, parent, _ string, _ bool, _ map[string]any) (context.Context, func(*gqlerrors.QueryError)) {
	if b := budget(ctx); b != nil {
		if parent == "Query" && b.fields.Add(1) > maxQueryFields {
			b.cancel(errBudget)
		}
		// Reserve space for per-field work and JSON punctuation on lists.
		if b.fields.Load() > 0 && b.output.Add(64) > maxOutputBytes {
			b.cancel(errBudget)
		}
	}
	return ctx, func(*gqlerrors.QueryError) {}
}

// Return one error instead of partial fields when the budget interrupts
// sibling resolvers. Check final data length as well for JSON escaping and
// structural overhead (e.g. keys and aliases).
func checkedResponse(ctx context.Context, response *graphql.Response) *graphql.Response {
	if errors.Is(context.Cause(ctx), errBudget) || len(response.Data) > maxOutputBytes {
		return &graphql.Response{Errors: []*gqlerrors.QueryError{{Message: errBudget.Error()}}}
	}
	return response
}

func chargeRead(ctx context.Context, row pgx.CollectableRow) error {
	if b := budget(ctx); b != nil {
		var n int64
		for _, col := range row.RawValues() {
			n += int64(len(col))
		}
		if b.read.Add(n) > maxReadBytes {
			b.cancel(errBudget)
			return errBudget
		}
	}
	return nil
}

// pgx.RowScanner exposes raw column sizes for QueryRow as well as Query.
type queryRow struct {
	ctx  context.Context
	dest []any
}

func (q queryRow) ScanRow(rows pgx.Rows) error {
	if err := chargeRead(q.ctx, rows); err != nil {
		return err
	}
	return rows.Scan(q.dest...)
}

func chargeOutput(ctx context.Context, n int) error {
	// Streaming subscriptions use a separate response per event. Only a
	// query has a cumulative budget across its fields.
	if b := budget(ctx); b != nil && b.fields.Load() > 0 && b.output.Add(int64(n)) > maxOutputBytes {
		b.cancel(errBudget)
		return errBudget
	}
	return nil
}

func textField(ctx context.Context, s *string) (*string, error) {
	if s != nil {
		if err := chargeOutput(ctx, len(*s)); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func stringList(ctx context.Context, items []string) ([]string, error) {
	n := 0
	for _, s := range items {
		n += len(s) + 3
	}
	return items, chargeOutput(ctx, n)
}
