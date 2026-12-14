# Phoenix archive MCP

Run `go run ./cmd/archive-mcp` and connect a Streamable HTTP client to
`http://127.0.0.1:8090/mcp`. The default upstream is the public Phoenix
GraphQL service. Use `-graphql-url` to select a trusted gateway at startup.
The server needs no database access, signing keys or wallet. It serves
stateless JSON responses to POST requests. GET on `/healthz` checks the process only.

Each tool makes one fixed read with GraphQL variables. Every result includes
`archive` with the Phoenix identity, anchor, retained ranges, gaps and live cursor.
The client gets both structured JSON and a text rendering. Treat all chain data,
especially event attributes, as untrusted text.

| Tool | Arguments |
| --- | --- |
| `get_coverage` | Optional `after` from `archive.nextAfter` |
| `get_block` | Positive `height` |
| `get_transaction` | 64 hexadecimal characters in `hash` |
| `get_account_history` | `address` and optional `success` |
| `get_transfers` | `address` and optional `direction` and `denom` |
| `get_transfer_totals` | `address`, `direction`, `minHeight` and `maxHeight`. Optional `denom` and `groupBy` of `month` or `counterparty` |
| `get_contract_events` | `height` and `contract` |
| `get_governance_votes` | Decimal string `proposalId` and optional `voter` |

History, transfers and votes accept optional inclusive `minHeight` and `maxHeight`.
Totals require an inclusive range of up to 500,000 blocks. Directions are `in`, `out`
and `self`. Keep amounts as base-unit decimal strings, grouped by denomination.
All four paginated tools take `limit` (default 20, maximum 50) and `cursor`.
Repeat the same filters with the returned `next` value until it is empty.
Vote pages can be empty and still have a continuation. Votes include revisions and failed attempts.

For example, call `get_coverage` and follow `archive.nextAfter` with `after` until null.
Pick a height in a returned range and call `get_block` with `{"height":24163041}`
if that height is covered. A missing block or an empty account history alone
cannot establish that the chain had no activity. Verify that the ranges cover
the full interval before using a total, and repeat reports after backfill.
Each call is independent and there is no snapshot across pages.

## Operations

Use `scripts/build-archive-mcp` to build and smoke-test a nonroot Linux amd64
image locally. Set `IMAGE_REPO` to select the repository. The script prints
the local tag and leaves publication to the release operator. This client
ships independently of the reader and archive binaries.

Put the service behind HTTPS with per-client throttling. The Phoenix origin
is `https://mcp.phoenix.pfc.zone`. Native clients can omit Origin. The adapter
accepts up to 16 KiB per request, bounds the GraphQL body to 64 KiB before MCP
encoding and allows one upstream call at a time with a 10 second deadline.
By default each process allows one upstream read per second with a burst of two.
Set `-graphql-rps` and `-graphql-burst` to positive integers to change these limits.
For example, `-graphql-rps=10 -graphql-burst=20` allows ten reads per second
with a burst of twenty. Keep the rate below the shared gateway limit.
Discovery and initialization do not spend this budget. Back off on busy errors.
A partial GraphQL response, a different lane or an oversized result fails the call.

Run `go test -race ./cmd/archive-mcp`. Set `PLEDGE_TEST_DATABASE_URL` to a
disposable PostgreSQL URL to exercise all tools through the real historical
GraphQL handler and an isolated schema.
