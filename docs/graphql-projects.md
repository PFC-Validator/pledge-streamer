# Publish a Verona GraphQL endpoint

A project owner writes a YAML file describing the events to index and the fields to expose. An operator checks the file, chooses the team name and runs one private `project-api` process per version. The same binary serves different projects. No resolver code or SQL goes into the manifest.

The [Verona accounts example](../examples/graphql/verona-accounts.yaml) exposes account registrations and fee-grant use. Its first height matches the fleet archive checkpoint. Use the verified identity of your own archive when running it elsewhere.

## Check the schema offline

Run from the repository root. The check reads the manifest and prints the route and GraphQL schema. It does not connect to PostgreSQL or verify that the archive contains the selected events.

```sh
go build -o bin/project-api ./cmd/project-api
set -- --manifest examples/graphql/verona-accounts.yaml --owner explorer \
  --slug verona --chain-id xion-mainnet-1 --incarnation 1 \
  --anchor-height 27234900 \
  --anchor-hash 5A986E7045F7B3D26BCB5E047D6C9419DA530811AB658F4350444AB408271CE5
bin/project-api "$@" --check
```

To create another endpoint, copy the manifest, give it a new name, and choose the collections and filters. For example, a wallet team could keep only the second collection, rename it to `sponsorships` and rename the `beneficiary` field and filter to `wallet`. Run the check with the new manifest path. A collection name becomes a query field. Its type becomes the GraphQL object returned for each matching event.

## Start the index and query service

Use two PostgreSQL connections supplied by the operator.

* `DATABASE_URL` uses a read-only archive role with SELECT on `lane_details`, `incarnations`, `live_cursors`, `blocks` and `transactions`. The worker must have started live ingestion. The service checks the slug, chain ID, incarnation and anchor before indexing.
* `PROJECT_DATABASE_URL` points to a dedicated project database or isolated schema. Give its role permission to create tables and indexes there. The project creates `project_progress` and `project_events`. It refuses storage that exposes the archive identity tables on the search path.

With both variables configured, run `bin/project-api "$@"` in the same shell. In another terminal, query the private endpoint.

```sh
curl -fsS http://127.0.0.1:8789/v1/verona/teams/explorer/accounts/graphql \
  -H 'Content-Type: application/json' \
  --data '{"query":"{ indexStatus { fromHeight throughHeight archiveHeight } accountRegistrations(first: 5) { nodes { height txHash address creator codeId } pageInfo { hasNextPage endCursor } } feeGrantsUsed(first: 5) { nodes { height sponsor beneficiary } } }"}'
```

The server reads contiguous committed heights, starting at `source.fromHeight`. Each batch commits the event rows and the cursor in one transaction. A restart resumes at the next unprocessed height. A gap or malformed required value stops that project and rolls back the current batch. The archive worker continues independently. Restart the project after addressing the cause. A changed definition needs a new version and a fresh backfill.

During backfill, `throughHeight` is the last indexed height. It starts one below `fromHeight`. `archiveHeight` is the latest contiguous archive cursor height. A result covers only the indexed window. `GET /readyz` returns 200 after the first indexed block when the projection is within 32 blocks of the archive. Check archive freshness separately.

## Filter and paginate

```graphql
query ByCreator($creator: String!, $after: String) {
  accountRegistrations(creator: $creator, first: 25, after: $after) {
    nodes { address creator height txHash txIndex eventIndex }
    pageInfo { hasNextPage endCursor }
  }
}
```

Filters match exact strings and combine with AND. Omit `after` on the first page. While `hasNextPage` is true, pass the previous `endCursor` with the same filters. Rows sort by descending height, transaction position and event position. Two events within one transaction remain distinct. New heights arrive ahead of the current page. Cursors bind the project definition, team, archive, collection and filters. They do not grant access.

## Supported manifest fields

Version 1 handles successful Verona transaction events. Every row includes `height`, `txHash`, `txIndex` and `eventIndex`. User-selected attributes have GraphQL type String. Mark a field `required: true` only when every matching event must contain a nonempty value. Missing optional fields return null. Typed Cosmos strings are unquoted once.

| Event type | Available attributes |
| --- | --- |
| abstractaccount.v1.EventAccountRegistered | contract_addr, creator, code_id |
| use_feegrant, set_feegrant | granter, grantee |
| tx | fee, fee_payer, acc_seq |
| message | sender, action, msg_index |
| execute | _contract_address |
| wasm-create_abstract_account | _contract_address, contract_address |

The host disallows raw authenticator data, signatures, arbitrary expressions and unknown attributes. A manifest is limited to 64 KiB, eight collections, 16 fields per collection and 100 rows per page. Values are limited to 512 bytes. Repeated attributes mapped to the same field stop the batch. Validate the mapping against representative blocks before publication.

## Publish and upgrade

The endpoint binds to numeric loopback only. Put an authenticated gateway in front of the exact versioned path and preserve the expected loopback Host header. The operator supplies the team name. The path alone does not authenticate callers. Do not expose archive database credentials or the private archive listener. On the current fleet the archive database is socket-only, so a project needs an authorized in-pod connection or a separately provisioned archive replica.

Run a new version on a separate loopback port, wait for backfill and compare the results. Route clients to the new version when ready. Keep the old process and index for rollback.

## Chain modules

The main archive and live GraphQL schemas select modules using both the stored slug and chain ID. Phoenix (`phoenix-1`) adds the [Terra module](../gqlapi/terra/module.go), including TLA reports and the `terra20` cohort filter. Verona (`verona` and `xion-mainnet-1`) adds `Transaction.veronaEvents`. Other identities get shared fields only. Queries selecting a field from the wrong chain now fail validation. The project service has its own schema with only the declared collections and `indexStatus`.
