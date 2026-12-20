# Pledge Streamer

Turn a CometBFT chain into live application feeds and a searchable PostgreSQL archive. Run the reader alone for low-latency observations, add an archive for historical queries, or use both. Your signal generators and aggregators can ship separately as Wasm files.

```text
CometBFT host or trusted RPC
  │
  └── reader ──┬── live Wasm generators ──► signals
               │
               └── recent blocks + results
                    └── archive worker ──► PostgreSQL ──► REST and GraphQL
                                             ├── optional Apache AGE graph
                                             └── Wasm aggregators ──► summary receipts
```

A live generator can flag the first successful transaction in a block. An aggregator can count successful and failed transactions over ten committed blocks and publish a receipt that clients can resume from. The first path favors freshness and can drop work. The second persists progress and waits for gaps to be filled.

## Streamer IBC Portal

[Run the standalone portal](apps/ibc/relay/cmd/streamer-portal/README.md) to compare receive and acknowledgement latency, explore chain and route dashboards, rank relayers, and inspect attributed packets. The [Docker guide](apps/ibc/relay/cmd/streamer-portal/examples/README.md) covers the demo and private mTLS reader connections.

## Start a reader

Use the Go version in [go.mod](go.mod). Set `RPC` to a trusted CometBFT RPC origin, `HEIGHT` to a recent retained height and `HASH` to the corresponding 64-digit hexadecimal block ID. Verify the checkpoint independently. The example uses Terra Phoenix.

```sh
mkdir -p bin
go build -o bin/ ./cmd/...
./bin/streamer --chain-id phoenix-1 --rpc "$RPC" \
  --anchor-height "$HEIGHT" --anchor-hash "$HASH"
```

Open [the local API directory](http://127.0.0.1:8798/) or inspect `/status.json`, `/health` and `/metrics`. The reader checks the chain, checkpoint, block linkage and result ordering. RPC mode trusts the provider for consensus and execution results. It replays from the checkpoint on restart. WebSocket notifications wake the reader and polling covers missed notifications.

| Source | Committed blocks and transactions | Local state | Tentative mempool |
| --- | --- | --- | --- |
| Standalone `streamer` | Trusted RPC | Unavailable | Unavailable |
| Embedded [CometBFT 0.38 adapter](adapters/comet38/reader.go) | Node block and result stores | Height-bound ABCI reads | Requires successful admission callback |
| Embedded [Tendermint 0.34 adapter](adapters/tendermint34/README.md) | Current committed head callback | Height-bound ABCI views | Unavailable |

Embed [reader](reader/reader.go) in the chain application for native access. Pass a configured `reader.Reader` and the running node's RPC environment to `comet38.Run`. Set `Config.Local` to `comet38.Local(env)` for operator-defined ABCI reads. For mempool feeds set `Config.Admissions` and wire `comet38.Admission(r)` into the host's successful CheckTx path. The event bus alone cannot supply these arrivals. Stop callbacks before closing the reader. The host owns P2P, consensus, application state and the SDK version.

## Load a live generator

Build the [example](extensions/testdata/signal/main.go) and create a manifest. These shell examples use `jq` and `shasum`.

```sh
GOOS=wasip1 GOARCH=wasm CGO_ENABLED=0 go build -buildmode=c-shared \
  -trimpath -ldflags="-s -w" -o bin/demo.wasm ./extensions/testdata/signal
jq -n --arg path "$PWD/bin/demo.wasm" \
  --arg sum "$(shasum -a 256 bin/demo.wasm | cut -c1-64)" \
  '{schema:1,lane:"phoenix-1",chain_id:"phoenix-1",incarnation:1,
    primary:"demo",modules:[{name:"demo",version:1,stream:"block",
    path:$path,sha256:$sum}]}' > bin/generators.json
```

Restart the reader with the same arguments plus `--generators bin/generators.json`. Check `/generators` and `/generators/demo/signals/latest`. The optional primary module also serves `/signals/latest`. An empty signals array is a valid result.

Choose one stream per module. Each invocation receives a JSON envelope and returns `{"signals":[]}` with up to 128 signal objects.

* `block` supplies the header and execution results for a fresh committed tip.
* `transactions` adds the ordered transaction bytes, encoded as base64, in one batch per block.
* `mempool` carries one tentative local admission. Use its sequence to distinguish arrivals at the same height. It cannot be the primary feed. Admission does not guarantee inclusion.

Operators install up to eight modules via absolute file paths and SHA-256 digests at startup. The sandbox supplies no wallet, signing, direct networking or SQL access. Each module can declare [cached HTTPS feeds and PostgreSQL views](inputs/README.md) under `inputs`. Embedded hosts can supply fixed `local` queries. Unavailable required inputs produce an error frame. Keep the listeners on a trusted network. They have no built-in user authentication or remote code upload.

See the [Phoenix failure-burst app](examples/failure-burst/) for a Wasm rule, tests and a Go client that follows the signal feed.

## Observe IBC transfers

Start with the [IBC installation and monitoring guide](docs/ibc-install.md) for a local console, a two-reader setup and unsigned per-leg metrics.

Use the [private IBC operator console](docs/ibc-admin.md) to monitor multiple Streamers, compare both ends of a path and review recovery requests.

The [IBC-only reader](docs/ibc-only.md) follows CometBFT blocks and verifies transfer proofs without running a full chain application.

The optional [IBC app](docs/ibc.md) tracks transfer sends, receipts, acknowledgements and timeouts on the committed feed. Compare both ends of a channel to measure delivery and model alternative timing without signing. The [per-chain relay worker](docs/ibc-relay.md) verifies proofs, updates clients and supports locally signed delivery, acknowledgement and timeout transactions.

## Archive and query

The archive commands support the `phoenix-1`, `pledge-1`, `pledge-2`, `pledge-3` and `verona` lanes. For Verona mainnet, pass `--slug verona --chain-id xion-mainnet-1` to the reader, worker and API. Use a dedicated PostgreSQL database and identical chain, lane, incarnation and checkpoint settings across processes. The worker applies migrations. Start it with a writer role, then use a separate reader role for the API.

```sh
DATABASE_URL="$WRITER_DSN" PLEDGE_READER_URL=http://127.0.0.1:8798 \
  ./bin/archive-worker --chain-id phoenix-1 --anchor-height "$HEIGHT" \
  --anchor-hash "$HASH" --fallback-rpc "$RPC"

# In a second terminal after the worker initializes the archive
DATABASE_URL="$READER_DSN" ./bin/archive-api serve --chain-id phoenix-1 \
  --anchor-height "$HEIGHT" --anchor-hash "$HASH"
```

The reader retains at most 128 blocks and 128 MiB. Supply an archive-capable fallback for pruned heights. Use `--fill-from` and `--fill-to` for an inclusive backfill, or add `--fill-only` for a one-off job. See [oldest-first parallel backfill](docs/backfill.md) for per-RPC limits, range selection and recovery. To ingest directly from RPC, omit `PLEDGE_READER_URL` and pass `--standalone-rpc --fallback-rpc "$RPC"`. For the optional graph projection, prepare an AGE-enabled database with [graph/setup.sql](graph/setup.sql) and add `--age` in standalone mode.

For read-only Phoenix access from an MCP client, see the [archive MCP guide](docs/archive-mcp.md).

| Local address | Purpose |
| --- | --- |
| 127.0.0.1:8798 | Reader status, signals, `/v1/head` and `/v1/block/{height}` |
| 127.0.0.1:8799 | Archive worker health and metrics |
| 127.0.0.1:8080 | Explorer REST |
| 127.0.0.1:8787 | Trusted archive REST, historical GraphQL at `/graphql`, replay and [summary receipts](docs/summary-api.md) |

See [user-defined GraphQL endpoints](docs/graphql-projects.md) for the Verona accounts example, schema preview, backfill and pagination. The archive selects chain-specific fields from the stored lane and chain ID.

See [token metadata and named state views](docs/token-metadata.md) for optional pinned application queries and the loopback GraphQL listener.

See the [historical GraphQL guide](docs/history-api.md) for store snapshots and changes, nested Cosmos messages, indexed contract events and the schema 3 upgrade procedure.

### Publish summaries

Build the [count example](extensions/testdata/count/main.go) with the same Wasm flags as the live generator. Set `PLEDGE_AGGREGATORS` on the worker to a manifest file like the following. Replace the path, digest and first height with your own values.

```json
{
  "schema": 1,
  "modules": [{
    "name": "count", "version": 1, "start_height": 100,
    "path": "/opt/streamer/count.wasm", "sha256": "<64 lowercase hex digits>"
  }]
}
```

The worker commits the module state, cursor and any new receipt atomically. Read `/summaries?name=count&version=1` after ten contiguous heights. A receipt describes an off-chain calculation. Use the [consumer guide](docs/summary-api.md) for deduplication and recovery.

## Test

```sh
go vet ./...
go test -race ./...
(cd adapters/comet38 && go vet ./... && go test ./...)
(cd adapters/tendermint34 && go vet ./... && go test -race ./...)
```

For integration tests set `PLEDGE_TEST_DATABASE_URL` to a disposable PostgreSQL 18 database and `PLEDGE_COUNT_WASM` to the compiled count example. Use a separate, disposable AGE database with the graph initialized for `PLEDGE_TEST_AGE_URL`.

Licensed under [Apache-2.0](LICENSE).

## Embedding in a downstream node

Use `reader.NewLiveFeed` for a host that already validates blocks and maintains its own block store. Pass a trusted Go detector or configure a Wasm manifest. A manifest takes precedence. Dispatch committed events with `comet38.Observe` or decoded pairs with `reader.PublishBlock`. Send successful CheckTx admissions to `Feed.PublishArrival` on a separate consumer. Stop the producer before closing the feed.

For historical access use `reader.RegisterSource` with a snapshot callback backed by `comet38.ReadPair`. `archive.Attach` opens an existing lane without changing the schema or registering a new incarnation. Check its immutable anchor against the expected checkpoint before writing. Compile the archive commands from their full module paths in the downstream Go module so the same pinned version supplies the libraries and executables.

A private build of the worker can restrict internal HTTP traffic with a linker setting such as `-ldflags="-X main.readerServices=demo=http://source.example:8798"`. Use a comma-separated list of exact lane and origin pairs. Restrict network access to the two processes. Unmodified builds accept HTTPS and numeric loopback.

### Private listeners and bounded reads

The reader, worker monitor and private archive listener check the requested host
and port against the listener address. Use the bound address, or localhost on a
loopback listener. A proxy must preserve the expected authority.

Replay clients must follow the opaque `after` cursor. Transfer and contract
entries may span multiple pages at the same height. A nonempty `next` field
indicates more items at that height. Append these chunks in order and mark the
height complete only when `next` is absent. Each digest covers the items in its
chunk. A chunk contains at most 4,096 rows and a page has a 16 MiB items budget.

Transfer totals and contract cohorts share one concurrent report slot per
handler. More than 50,000 matching input rows returns HTTP 422 without partial
totals. Use a smaller window for transfers or an offline report for large
cohorts. The cohort lower date bound still applies after the first call.

Each GraphQL operation has a budget of 16 top-level fields, 16 MiB of raw
database rows and 16 MiB for projected output including field overhead.
PostgreSQL measures the selected rows in page order, including binary record
framing, against the remaining read allowance at statement start. It withholds
values starting at the first over-budget row. The service also charges actual
row bytes across concurrent resolvers, which can start with the same allowance.
The final JSON data also has a 16 MiB limit. When a budget is exceeded the
operation returns an error without partial results. Request smaller pages or
fewer large fields. The event decoder conservatively counts opening
braces and permits up to 32,768 per operation. See [graph maintenance](graph/README.md)
before upgrading the optional AGE projector.
