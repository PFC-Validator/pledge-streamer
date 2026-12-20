// Package gqlapi serves a bounded read-only archive and live GraphQL feed.
package gqlapi

import (
	"context"
	"errors"
	"sync"

	"github.com/PFC-Validator/pledge-streamer/appviews"
	"github.com/PFC-Validator/pledge-streamer/gqlapi/terra"
	"github.com/PFC-Validator/pledge-streamer/internal/tokenmeta"

	graphql "github.com/graph-gophers/graphql-go"
	"github.com/jackc/pgx/v5/pgxpool"
)

const queryStart = `
type Query {
` + archiveFields + reportFields + governanceFields + historyFields + tokenFields + viewFields + `
 block(height: Int): Block
 blocks(limit: Int, before: Int): [Block!]!
 transaction(hash: String!): Transaction
 transactions(height: Int, limit: Int, before: String, address: String, role: String, success: Boolean, sender: String, contract: String, messageType: String, minHeight: Int, maxHeight: Int, from: String, until: String): [Transaction!]!
 transactionHistory(height: Int, limit: Int, before: String, address: String, role: String, success: Boolean, sender: String, contract: String, messageType: String, minHeight: Int, maxHeight: Int, from: String, until: String): TransactionPage!
 accountActivity(address: String!, role: String, height: Int, limit: Int, before: String, success: Boolean, minHeight: Int, maxHeight: Int, from: String, until: String): TransactionPage!
 contractEvents(height: Int!, contract: String): [ContractEvent!]!
}
` + archiveTypes + reportTypes + governanceTypes + historyTypes + tokenTypes + viewTypes + `
`
const subscriptionSDL = `
type Subscription {
 blocks: Block!
 transactions: Transaction!
 contractEvents(contract: String): ContractEvent!
 mempool: MempoolArrival!
}
`
const objectSDL = `
type Block { height: Int!, hash: String!, time: String!, proposer: String!, txCount: Int!, header: String, lastCommit: String, blockResults: String, txs: [String!] }
type Transaction { height: Int!, index: Int!, hash: String!, code: String!, gasWanted: String!, gasUsed: String!, blockTime: String, memo: String, rawTx: String, result: String, messages: [Message!], roles: [String!], cursor: String }
type Message { index: Int!, typeUrl: String!, sender: String, contractAddress: String, body: String }
type TransactionPage { items: [Transaction!]!, next: String! }
type Attribute { key: String!, value: String! }
type ContractEvent { height: Int!, txHash: String!, txIndex: Int!, eventIndex: Int!, type: String!, contract: String!, attributes: [Attribute!]! }
type MempoolArrival { height: Int!, hash: String!, sequence: String!, receivedAt: String!, txBase64: String!, tentative: Boolean!, dropped: String! }
`

const querySDL = queryStart + cohortField

// Schema describes the shared live fields. Archive-specific fields are added at startup.
const Schema = "schema { query: Query subscription: Subscription }\n" + querySDL + subscriptionSDL + objectSDL

// Use the persisted archive identity for both embedded and historical APIs.
// A chain ID alone is insufficient for rehearsal lanes.
type chainModule struct {
	extension       string
	cohorts         string
	configure       func(*Root, Options)
	attributes      map[string]string
	senderPredicate func(string) (string, error)
}

func moduleFor(slug, chain string) chainModule {
	switch {
	case slug == "phoenix-1" && chain == "phoenix-1":
		return terraModule
	case slug == "verona" && chain == "xion-mainnet-1":
		return veronaModule
	default:
		return chainModule{cohorts: cohortField}
	}
}

func (r *Root) schema(live bool) (*graphql.Schema, error) {
	sdl := "schema { query: Query }\n"
	if live {
		sdl = "schema { query: Query subscription: Subscription }\n" + subscriptionSDL
	}
	return graphql.ParseSchema(sdl+queryStart+r.module.cohorts+objectSDL+r.module.extension, &schemaRoot{r}, limits()...)
}

// The standalone archive service has no commit observer or mempool. Its
// introspection schema omits subscriptions rather than leaving them idle.
func Historical(db *pgxpool.Pool, id int64) (*graphql.Schema, error) {
	return HistoricalWithSnapshots(db, id, "")
}

// HistoricalWithSnapshots enables an optional local Phoenix snapshot file.
func HistoricalWithSnapshots(db *pgxpool.Pool, id int64, path string) (*graphql.Schema, error) {
	return HistoricalWithShadow(db, id, path, false)
}

// HistoricalWithShadow opts a verified Phoenix lane into parallel read-only reports.
func HistoricalWithShadow(db *pgxpool.Pool, id int64, path string, enabled bool) (*graphql.Schema, error) {
	return HistoricalWithOptions(context.Background(), db, id, Options{TLASnapshot: path, TLAShadow: enabled})
}

// Options configures local read-only projections for one archive incarnation.
type Options struct {
	ViewPlan      string
	TLASnapshot   string
	TLAShadow     bool
	TokenSnapshot string
}

func configured(ctx context.Context, db *pgxpool.Pool, id int64, opts Options) (*Root, error) {
	tokens, err := loadTokens(ctx, db, id, opts.TokenSnapshot)
	if err != nil {
		return nil, err
	}
	plan, err := appviews.Load(opts.ViewPlan)
	if err != nil {
		return nil, err
	}
	// Database-free callers use the original Phoenix snapshot/test schema.
	slug, chain := "phoenix-1", "phoenix-1"
	if db != nil {
		if err := db.QueryRow(ctx, "SELECT l.slug,i.chain_id FROM incarnations i CROSS JOIN lane_details l WHERE i.id=$1 AND l.singleton", id).Scan(&slug, &chain); err != nil {
			return nil, errors.New("cannot determine GraphQL archive identity")
		}
	}
	var cache *appviews.Cache
	if plan != nil {
		if db == nil || plan.Slug != slug || plan.ChainID != chain {
			return nil, errors.New("state view archive identity mismatch")
		}
		cache = &appviews.Cache{Plan: plan}
	}
	r := &Root{module: moduleFor(slug, chain), views: cache, db: db, id: id, tokens: tokens}
	if r.module.configure != nil {
		r.module.configure(r, opts)
	}
	return r, nil
}

func HistoricalWithOptions(ctx context.Context, db *pgxpool.Pool, id int64, opts Options) (*graphql.Schema, error) {
	root, err := configured(ctx, db, id, opts)
	if err != nil {
		return nil, err
	}
	return root.schema(false)
}

func limits() []graphql.SchemaOpt {
	return []graphql.SchemaOpt{graphql.UseFieldResolvers(), graphql.Tracer(budgetTracer{}), graphql.MaxDepth(12), graphql.MaxSelections(512), graphql.MaxParallelism(4), graphql.MaxQueryLength(32768), graphql.OverlapValidationLimit(5000)}
}

type Block struct {
	Height, TxCount                  int32
	Hash, Time, Proposer             string
	Header, LastCommit, BlockResults *string
	Txs                              *[]string
}
type Transaction struct {
	Height, Index                          int32
	Hash, Code, GasWanted, GasUsed         string
	BlockTime, Memo, RawTx, Result, Cursor *string
	Messages                               *[]Message
	Roles                                  *[]string
}
type ContractEvent struct {
	Height, TxIndex, EventIndex int32
	TxHash, Type, Contract      string
	Attributes                  []Attribute
}
type Attribute struct{ Key, Value string }
type MempoolArrival struct {
	Height                                        int32
	Hash, Sequence, ReceivedAt, TxBase64, Dropped string
	Tentative                                     bool
}

func ContractFrom(height int32, txHash string, txIndex, eventIndex int32, kind string, attrs []Attribute) *ContractEvent {
	for _, a := range attrs {
		if a.Key == "_contract_address" && a.Value != "" {
			return &ContractEvent{height, txIndex, eventIndex, txHash, kind, a.Value, attrs}
		}
	}
	return nil
}

// Every subscriber has a bounded mailbox. Disconnect slow consumers instead
// of silently dropping a committed record or blocking the consensus reader.
type stream[T any] struct {
	mu   sync.Mutex
	subs map[chan *T]func(*T) bool
}

func (s *stream[T]) subscribe(ctx context.Context, filter func(*T) bool) (<-chan *T, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.subs) >= 64 {
		return nil, errors.New("subscription limit reached")
	}
	if s.subs == nil {
		s.subs = make(map[chan *T]func(*T) bool)
	}
	ch := make(chan *T, 128)
	s.subs[ch] = filter
	context.AfterFunc(ctx, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if _, ok := s.subs[ch]; ok {
			delete(s.subs, ch)
			close(ch)
		}
	})
	return ch, nil
}
func (s *stream[T]) publish(x *T) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for ch, match := range s.subs {
		if match != nil && !match(x) {
			continue
		}
		select {
		case ch <- x:
		default:
			delete(s.subs, ch)
			close(ch)
		}
	}
}
func (s *stream[T]) active() bool { s.mu.Lock(); defer s.mu.Unlock(); return len(s.subs) > 0 }

type Root struct {
	views  *appviews.Cache
	tokens map[tokenmeta.Key]*tokenResult
	module chainModule
	*terra.Module
	db       *pgxpool.Pool
	id       int64
	blocks   stream[Block]
	txs      stream[Transaction]
	events   stream[ContractEvent]
	arrivals stream[MempoolArrival]
}
type QueryResolver struct{ *Root }
type SubscriptionResolver struct{ *Root }

func (r *Root) Query() *QueryResolver               { return &QueryResolver{r} }
func (r *Root) Subscription() *SubscriptionResolver { return &SubscriptionResolver{r} }

func New(db *pgxpool.Pool, id int64) (*Root, *graphql.Schema, error) {
	return NewWithOptions(context.Background(), db, id, Options{})
}

func NewWithOptions(ctx context.Context, db *pgxpool.Pool, id int64, opts Options) (*Root, *graphql.Schema, error) {
	r, err := configured(ctx, db, id, opts)
	if err != nil {
		return nil, nil, err
	}
	schema, err := r.schema(true)
	return r, schema, err
}
func (r *SubscriptionResolver) Blocks(ctx context.Context) (<-chan *Block, error) {
	return r.blocks.subscribe(ctx, nil)
}
func (r *SubscriptionResolver) Transactions(ctx context.Context) (<-chan *Transaction, error) {
	return r.txs.subscribe(ctx, nil)
}
func (r *SubscriptionResolver) Mempool(ctx context.Context) (<-chan *MempoolArrival, error) {
	return r.arrivals.subscribe(ctx, nil)
}
func (r *SubscriptionResolver) ContractEvents(ctx context.Context, args struct{ Contract *string }) (<-chan *ContractEvent, error) {
	if args.Contract == nil {
		return r.events.subscribe(ctx, nil)
	}
	name := *args.Contract
	if name == "" || len(name) > 128 {
		return nil, errors.New("invalid contract")
	}
	return r.events.subscribe(ctx, func(e *ContractEvent) bool { return e.Contract == name })
}
func (r *Root) HasCommits() bool {
	return r != nil && (r.blocks.active() || r.txs.active() || r.events.active())
}
func (r *Root) HasMempool() bool                  { return r != nil && r.arrivals.active() }
func (r *Root) PublishBlock(x *Block)             { r.blocks.publish(x) }
func (r *Root) PublishTransaction(x *Transaction) { r.txs.publish(x) }
func (r *Root) PublishEvent(x *ContractEvent) {
	if x != nil {
		r.events.publish(x)
	}
}
func (r *Root) PublishArrival(x *MempoolArrival) { r.arrivals.publish(x) }
