# Private summary feed

Use `GET /summaries` to build a feed from the durable outputs of one archive aggregation module. A receipt describes a range of committed blocks that a worker processed. It carries the module’s summary and provenance. These receipts are local projections. A transaction’s execution result still comes from the canonical block and transaction APIs.

The worker writes each receipt and advances the module’s state and checkpoint in one PostgreSQL transaction. Consumers read the resulting outbox independently. Each consumer maintains its own delivery checkpoint. Reading a page leaves the module and its state unchanged.

## Connect

Set `PLEDGE_AGGREGATORS` on the archive worker to its manifest path. Use a module name and version from that manifest. The query service needs read access to the regular archive tables and to `archive_aggregators` and `archive_receipts`. It reads the module metadata without returning the worker’s internal state.

The archive API serves this endpoint on its private listener, normally port 8787. Explorer REST on port 8080 has no summary route. Keep the private listener inside the trusted network and use port forwarding for local access.

To start the API against an existing archive, set `DATABASE_URL` for a read-only role. Use the same chain, lane, incarnation and verified block anchor as the worker. Both anchor arguments are required. This example binds both listeners to loopback.

```sh
archive-api serve --listen=127.0.0.1:8080 --private-listen=127.0.0.1:8787 \
  --slug="$LANE" --chain-id="$CHAIN_ID" --incarnation="$INCARNATION" \
  --anchor-height="$ANCHOR_HEIGHT" --anchor-hash="$ANCHOR_HASH"
```

Use `GET /readyz` on the private listener to verify archive access. The API directory at `/` includes a GraphQL query console, replay routes and the summary feed. The standalone streamer has its own directory for blocks and signals.

For a module named `bank` at version 1, the first page and the next page can be read as follows.

```sh
feed='http://127.0.0.1:8787/summaries?name=bank&version=1&limit=32'
page=$(curl --fail --silent --show-error "$feed")
printf '%s\n' "$page" | jq '.receipts'
after=$(printf '%s\n' "$page" | jq -r '.after // empty')
if [ -n "$after" ]; then
  curl --fail --silent --show-error "$feed&after=$after"
fi
```

| Parameter | Meaning |
| --- | --- |
| `name` | Required. A lowercase letter followed by up to 62 lowercase letters, digits, underscores or hyphens. |
| `version` | Required. Positive integer through 2147483647. Each version has its own checkpoint. |
| `limit` | Optional. A page contains up to 32 receipts by default, with a maximum of 64. |
| `after` | Optional. Opaque URL-safe cursor from the last committed page. Omit it for the earliest retained range. |

Use each parameter at most once. Send integers in decimal without leading zeroes.

## Read a page

A successful response has `schema: 1`. Fields `lane`, `chain_id`, `incarnation`, `name`, `version` and `code_sha256` identify the stream. The cursor binds these values, the archive anchor, the starting height and the selected store profile.

Each item in `receipts` contains a stable `receipt_id`, an inclusive `from_height` and `through_height`, the final `block_hash`, an `input_sha256` digest covering the inputs for that range and the module-defined JSON object `summary`. Hashes and IDs are lowercase hexadecimal. Items are ordered by increasing `through_height`. Adjacent ranges meet without overlap or omissions, even when a module only emits a summary every few blocks. There is no ordering guarantee across modules.

| Progress field | Meaning |
| --- | --- |
| `start_height` | First block configured for this module version. |
| `expired_through` | Last block covered by purged receipts, or 0. A fresh read begins at the greater of `start_height` and `expired_through + 1`. |
| `receipt_from` | First block in the next, as yet unpublished, range. |
| `next_height` | Next block the worker will process. This can be ahead of `receipt_from` while a summary accumulates. |
| `after` | Cursor for the last receipt in the page. An empty page preserves the supplied cursor. If no receipt has been returned yet, this field is absent. |
| `more` | True when the module has already published another range after this page. |

For example, a module may emit at heights 103 and 108, then process height 109 without emitting. With a start height of 100 and `limit=1`, the first page covers 100–103 with `more=true`. The next page covers 104–108 with `more=false`. A further poll returns an empty list, the previous cursor, `receipt_from=109` and `next_height=110`. Keep polling from that cursor. Using the worker checkpoint as the consumer cursor would miss the start of the next range.

## Resume safely

Keep a separate durable cursor for each archive lane, incarnation, module and version. Process one page at a time in order. In a single transaction in the consumer database, insert receipts with a unique key on `receipt_id`, apply effects only for newly inserted IDs and save the returned cursor. Commit before requesting the next page. On failure, retry from the last committed cursor. For external effects, persist an outbound job in that same transaction and pass its receipt ID as the downstream idempotency key. Retries can deliver a receipt more than once.

Every page uses a consistent, read-only database snapshot. When `more` is false, wait before polling again. An empty page does not prove that the worker is current. Compare `next_height` with archive coverage and inspect the worker’s aggregator metrics to detect lag or a stopped module. Previously registered versions remain readable after a worker changes its manifest.

## Errors and retention

The private service returns JSON with an `error` field.

| HTTP | Error | Action |
| --- | --- | --- |
| 400 | `invalid_parameters` | Correct malformed, repeated or unknown parameters. |
| 404 | `summary_not_configured` | No aggregation schema exists or this module version has no registered checkpoint. Check the worker manifest and module load status. |
| 409 | `cursor_mismatch` | Check the module version, archive identity and previously committed receipt. Do not advance automatically. |
| 410 | `cursor_expired` | Retention has removed the cursor’s receipt. Reconcile the gap from another source before explicitly starting at the retained floor. |
| 503 | `summary_unavailable` | A database read, schema check or range continuity check failed. Keep the cursor and retry. Investigate persistent failures. |

`archive-retention` inspects by default. With `--apply`, it keeps the current UTC month and 48 complete prior months. Each summary expires with its final block’s month. Batched removal advances the per-module expiry watermark in the same transaction. The module state and checkpoint remain in place. A consumer that requires longer history should durably store its own receipts before expiry.
