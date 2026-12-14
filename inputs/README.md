# Cached program inputs

Configure the operator's named sources using this `inputs.Config` object. Each configured input is required. Use a distinct provider for programs with different permissions.

```json
{
  "feeds": [
    {"name":"luna_usd","url":"https://prices.example.org/luna","poll_seconds":5,"max_age_seconds":30}
  ],
  "views": [
    {"name":"positions","schema":"reporting","view":"positions_by_owner","poll_seconds":2,"max_age_seconds":12}
  ]
}
```

Construct a provider with `inputs.New(ctx, cfg)`. Run `provider.Run(ctx)` in the background, cancel it and wait for it to stop before calling `provider.Close()`. The first poll starts immediately. Each worker waits its configured interval between attempts. A failed attempt leaves the previous observation usable until its original expiry. No network or database access occurs in `Snapshot(height, now)`.

Feed endpoints return HTTP 200 and a JSON object like this one.

```json
{"as_of":"2026-12-12T12:34:56Z","height":710,"data":{"price":"2.001","currency":"USD"}}
```

Use a source-generated RFC 3339 timestamp and non-null data. Include an integer height for chain-derived values. Omit height for independent off-chain observations. Use HTTPS. HTTP is available for loopback fixtures. Redirects are rejected. Prices supplied as decimal strings retain exact precision.

Set `READNODE_QUERY_URL` only when using views. Use a dedicated login with schema USAGE and SELECT on the exact views it needs. Do not reuse the archive writer. Use reviewed, schema-qualified views with explicit output columns, deterministic ordering and a source-derived `as_of timestamptz` on every row. Include `height bigint` for chain data. The provider checks view type and role privileges on startup and uses a read-only transaction with a three-second statement timeout. Programs cannot provide SQL or identifiers.

Snapshots are keyed by input name. Each value has the feed envelope above. A view's data is the array of all rows, with the oldest timestamp and highest height in the envelope. A missing observation, empty view, stale source, future timestamp or height above the trigger makes the snapshot unavailable. Only the latest observation is cached. Historical processing must preserve its original inputs for replay. A wall-clock feed does not establish a price at an earlier block.

Views may expose up to 128 scalar columns of text, varchar, bytea, boolean, integer, floating point, numeric, date, timestamp or UUID types. Cast complex values to bounded text in the view. The newest row must be at or before the trigger time.

The provider permits 16 sources, 64 KiB per source payload, 128 rows per view and five seconds per poll. Configure polls from 1 to 3,600 seconds and maximum age from the polling interval to 86,400 seconds. Leave headroom for polling latency.

## Test

Run `go test ./inputs`. For the optional integration test create this fixture in a disposable PostgreSQL database. The fixture uses the current time solely to generate fresh test data.

```sql
CREATE ROLE query_test LOGIN;
CREATE VIEW public.quotes AS SELECT now() AS as_of, 8 AS height, '2.50' AS price;
GRANT SELECT ON public.quotes TO query_test;
```

Set `PLEDGE_INPUTS_TEST_URL` to the connection URL for the fixture's query_test role and run `go test -count=1 ./inputs`.
