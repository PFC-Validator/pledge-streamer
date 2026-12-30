# TLA liquidity on the Phoenix archive

The read-only archive query accepts the explorer contract below. With no validated snapshot configured, the field is null. Optional source files are nullable. The first three fields are JSON strings. Parse them once, preserve the provider's dates and show any coverage warnings.

```graphql
query Liquidity {
  tlaLiquidity {
    thenNow current earning
    source asOf builtAt coverage gaps digest estimates
  }
}
```

## Bootstrap

Run `go run ./cmd/tla-snapshot -dir /data/tla` outside the archive pod. The importer reads [then-now](https://raw.githubusercontent.com/thealliancedao/tla-core/main/tla-whales/then-now.json), [current](https://raw.githubusercontent.com/thealliancedao/tla-core/main/tla-whales/current.json) and [earning](https://raw.githubusercontent.com/thealliancedao/tla-core/main/tla-whales/earning.json) from the public TLA repository. Use `-input DIR` with the three named files for an offline import. Run after each provider update. Each successful run writes a dated, content-addressed file and atomically replaces latest.json. Invalid responses leave the previous file in place.

Mount the directory read-only on the archive API using a shared reader UID, and set `PLEDGE_TLA_SNAPSHOT=/data/tla/latest.json` on the Phoenix archive API instances that need the field. The public gateway has its own API instance. The importer needs outbound access or staged files. The API never fetches a URL. The file cache checks for updates once a minute under load. A failed refresh keeps the last valid data. Clients should show the as-of time even when the file is old.

## Meaning and gaps

The three source documents are published snapshots. The provider already combines direct LP ownership and amp-backed ownership in each holder's LP units. The optional estimates string independently divides these units by the pool total and multiplies by the weekly USD reward divided by the published LUNA price. It groups results by holder, protocol and holder kind. These are weekly LUNA estimates. No unassigned stake is distributed and no second position is added for the compounder. The importer rejects duplicate holders, shares exceeding the pool total, inconsistent dates and invalid totals. A missing reward quote cannot be treated as a zero claim.

When the price series closes before the holder capture, the importer requires the period's holder read time to match the capture exactly, and the earnings document must share the period build time and capture date. The build must follow or coincide with the capture on that day. For gaps longer than one UTC day, the period and earnings reports must also carry the same nonempty publisher version. The API retains the price date in `asOf`, reports both dates in `gaps` and leaves `estimates` null. Holder totals and uniqueness checks still apply. Deploy the matching validator on the API before allowing the importer to write this form.

An archive-only reconstruction still needs a height-versioned registry of staking contracts and compounders, and complete history. Page contractEventHistory per contract and range through every cursor, require complete ranges, verify transaction success and deduplicate by height, transaction index and event index. Use stake, unstake and claim events for flows. Claims that lack a pool identifier remain wallet-level. Read the staking contract's direct balances at the same height as bank denom owners and total amp supply. Exclude the compounder's direct stake and distribute it once over amp holders in proportion to units held. Compare the sum with on-chain pool totals and report the residual. Historical holder snapshots require captured bank and Wasm state or a replay from a trusted checkpoint. Historical USD valuations and weekly reward rates need timestamped prices, pool reserves, LP supply and emission schedules. Retain the source timestamps and gaps when comparing periods. None of those missing inputs is inferred from today's balances.

## Browser access

The private cluster repository manages public preflight in `PFC/phoenix-reader/peer/archive/public-graphql/nginx.conf`. The gateway currently rejects OPTIONS and allows only its own origin or requests without Origin. Keep Streamer's same-origin checks in place. A separate gateway change should allow exactly `https://explorer.pfc.zone` in the existing origin map, return 204 only for that origin's OPTIONS preflight requesting POST with Content-Type, and send Access-Control-Allow-Origin for that exact origin plus Vary Origin on preflight and POST responses. Include Access-Control-Allow-Methods POST and Access-Control-Allow-Headers Content-Type on the preflight. Preserve the existing origin rejection, proxy header stripping and rate limits. Verify browser preflight and POST over the public hostname after that independent change.

## Shadow checkpoints for Phoenix

The optional collector snapshots selected CosmWasm state and bank balances. It runs independently of the per-block store listener and has no signer, production API dependency or access to private keys. Keep the existing snapshot importer, public query and bank journal running unchanged.

Build the two commands from this checkout and use a writable persistent directory dedicated to the collector. Select a Phoenix LCD that returns the pinned height on every state response and retains the selected block for the whole run. The following example sets a request ceiling of three per second and waits an hour after every attempt.

```sh
go build -o ./tla-checkpoint ./cmd/tla-checkpoint
go build -o ./tla-index ./cmd/tla-index
./tla-checkpoint -lcd "$PHOENIX_LCD" -dir /data/tla-shadow -rps 3 -every 1h
```

Omit `-every` for one capture. For a retained historical block, also pass `-height H`. The collector pins the block number and cross-checks its hash and time at the end. It requires matching height headers on all smart, raw-state and bank reads. An LCD is trusted to answer truthfully at that height. The checkpoint carries no cryptographic state proof.

Each immutable gzip file contains one block's registry, all four staking groups, applied distributions, gauge and connector inputs, compounder configuration, direct share keys, amp denoms, owner balances and bank supply. Raw reads scan the staking `shares` and compounder `asset_config` namespaces only. The collector stores pool reserves and LP supply where available. Failed pair discovery, gauge previews or emission input lookups appear under `Gaps`. A pool in the single group can still be an LP. The collector uses the staked token identity to select a query. It never treats an LP lookup failure as evidence of a standalone asset.

Standalone observations keep `Pair` empty and `Reserves` null. Read `SingleAsset` in the checkpoint or `tla_shadow.pools.single_asset` in PostgreSQL. `Custody` measures the staking contract's token balance, which can include fees. Use `Total` and reconciled shares for stake. `Supply` is the staked token's supply and is separate from the compounder receipt supply.

| Kind | Height-pinned inputs |
| --- | --- |
| `creda_v_supply` | CW20 balance and token supply for vcausdci and vcawbtc, plus the Creda market state verified against the proxy and underlying denom |
| `eris_stake` | ampCAPA bank balance and supply, plus Eris hub backing and exchange rate. The hub share total must match the bank supply. |
| `ibc_voucher` | Phoenix balance and local bank supply, plus the denom trace verified against its ICS-20 hash. The trace identifies xASTRO on Neutron. It conveys no remote price or exchange rate. |

Historical files remain readable. Collect a corrected historical height in a separate directory and select one observation per height before import. Keep original files immutable.

Unattributed LP includes integer rounding, missing wrapper mappings and shares owned by the wrapper itself. No residual is spread across other holders.

Checkpoint storage must support durable file sync and same-directory hard links. A single sample measured about 48 KiB compressed, roughly 410 MiB for a year of hourly samples at that size, excluding database copies and backups. Measure actual growth and set retention before enabling a long-lived job. Back up immutable files off the reader volume before pruning. Never replace a failed historical sample with a newer height.

### Verify each capture and recover a gap

```sh
gzip -t "$CHECKPOINT"
gzip -dc "$CHECKPOINT" | jq '{Height,Hash,Time,Gaps,groups:(.Groups|keys),pools:([.Groups[].Pools[]]|length)}'
./tla-index -compare /data/tla/current.json "$CHECKPOINT"
```

The comparison expects the published raw `current.json` document. It prints both source times, LP deltas, changed holder counts, rounding residuals and unique pools. A timestamp mismatch prevents declaring parity. Compare like heights before any public cutover. Watch checkpoint age, missing expected intervals, `Gaps` and stderr for `uncollected`. A missing core response, repeated pagination cursor, conflicting height, share mismatch or owner/supply mismatch aborts publication. The recurring process retries on the next interval. Retry a failed height manually while retained. If a provider has pruned that version, record the gap and use an archival application state source or a replay. Block events alone cannot restore historical balances.

### Indexing

Point `DATABASE_URL` at a separate test copy of the Phoenix archive with indexed history. Select the numeric database ID from `incarnations` whose chain is `phoenix-1`. The following explicit installation creates the optional `tla_shadow` schema. No normal archive migration or public GraphQL code invokes it.

```sh
./tla-index -install -incarnation "$ID" /data/tla-shadow/phoenix-1-*.json.gz
./tla-index -incarnation "$ID" -batches 20
psql "$DATABASE_URL" -c 'SELECT * FROM tla_shadow.ranges ORDER BY lower_height DESC LIMIT 20'
```

Import in ascending height order. A repeated identical file is harmless. Conflicts, out-of-order inserts and block hash or time mismatches stop the import. Each pair of unchanged registry observations bounds one interval, open at the lower height and closed at the upper. The indexer commits at most 1,000 blocks per transaction. A missing or incompletely indexed block, missing transaction, ambiguous relevant attribute or changed registry stops that interval and records a gap. Rerun after archive repair. A changed registry needs intermediate checkpoints and a separate rebuilt shadow schema to narrow the boundary. Matching endpoint registries cannot exclude an intervening change that was reversed. No flows are inferred before the first or after the latest checkpoint.

`tla_shadow.checkpoints` keeps the source data, including applied rewards and votes. `pools` stores integer direct and amplified holder positions and residuals. `flows` identifies each successful transaction event once, retaining original attributes. A claim with multiple or absent asset identifiers stays at wallet level. LP movement, reward updates and observed reserve changes are distinct. The optional shadow report below derives spot valuations and gross estimates. Full per-block Wasm write capture remains separate. Keep these shadow tables outside production until retention, monitoring, provider availability and historical parity are verified.

### Reader impact

The Phoenix reader currently seeds a bank-only profile. Its capture listener hashes the sorted store list into the journal path and limits a block to 100,000 writes and 8 MiB before encoding. The archive source envelope allows 24 MiB. Adding the entire Wasm store would change profile identity and risk losing bank continuity. This collector leaves that path untouched. A future in-process listener needs a separate, metered contract-prefix journal and a measured high-water mark for backlog and disk before activation.

For the PostgreSQL integration test, point `TLA_EMPTY_TEST_DATABASE` at a disposable empty PostgreSQL database and run `go test -race ./internal/tla/... ./cmd/tla-checkpoint ./cmd/tla-index`. The test installs the shadow schema only there and uses temporary archive tables.

## Running the shadow projection

The scheduled process reads a read-only mount of the existing collector directory. Use one worker per incarnation. The database must be the verified Phoenix archive. Install projection.sql as a schema owner before granting the runtime role access.

```sh
tla-index -incarnation 1 -dir /data/tla-shadow -reports -batches 24
```

The runner checks the last observation again before appending newer files. A repaired file takes precedence only for an incomplete original with matching height, hash and timestamp and zero remaining gaps. Do not move a corrected file into an already imported sequence. The worker fails on conflicting observations. The archive worker fills block gaps. On retry, the indexer resumes the first incomplete interval. Monitor through_height, gap and the last published report independently. A pending observation is not evidence of flow coverage.

For sparse history, collect a reference at a retained height using the same collector. The following commands verify it against the canonical archive and rebuild a report atomically. Reference observations never advance event coverage. A missing canonical block must first be backfilled. A pruned application version requires a historical LCD or deterministic replay.

```sh
tla-index -incarnation 1 -baseline "$REFERENCE" -rebuild "$CLOSED_HEIGHT"
```

Set PLEDGE_TLA_SHADOW=1 only on the Phoenix archive API. The new query returns JSON in a nullable String. Omit height for the latest complete interval. A missing or disabled report returns null. The existing external feed is independent.

```graphql
query Parity($height: Int) {
  tlaLiquidity { asOf digest }
  tlaLiquidityShadow(height: $height)
}
```

Version 1 keeps raw quantities as decimal strings. Read Groups by staking group, then Pools by the full CW20 or native asset key. Positions splits Direct and Amplified. Unattributed retains integer residuals. Flows covers (AfterHeight, Height] and preserves transaction and event identity. A null asset on a claim means wallet-level only. Claimed quantities stay in raw reward units.

Movement uses the closest observation at or up to two hours before each 30 or 90 day target. StartTime and StartHeight identify the actual reference. StartPositions supports per-holder comparisons. DeltaUnits is net stake movement including any non-deposit adjustments. FlowULuna uses that change at the opening unit quote. RepricingULuna uses ending quantity times the unit price change. Only the event list establishes individual transactions. No available baseline means an explicit gap.

LunaUSD uses the stable LUNA/USDC.inj reserve ratio assuming a one-dollar stablecoin. ULunaPerUnit is a spot estimate. PriceSource identifies the method and contract addresses. Direct LUNA pairs value both sides at the reserve spot ratio. For other pairs, the worker prices each available leg from the direct market with the largest LUNA reserve at the same height. Two priced legs are added. A single priced leg assumes equal reserve values and is marked one_market_equal_value. Creda receipts use the validated supply index and a quote for the underlying denom. Prices always use atomic units. Concentrated or non-constant-product pools, thin markets, stale rates and stablecoin depegs can skew results. Missing prices stay null.

BudgetWindow identifies the observed callback interval for each group. Use successful receipt callbacks over the preceding seven days. The first callback establishes the opening time. Its payment is excluded because its earning period started earlier. The worker divides later payments by elapsed time between the first and last callbacks and extrapolates to a week using the closing connector share and LST rates. A single observation, a last sample older than one day, unknown payment units or missing rates leave estimates null. Short windows can be volatile. Applied distributions allocate the run rate by pool, then integer positions by holder. Gross simple APR annualizes that estimate against closing stake value. Residuals receive no credit.

The gauge period and applied weights change independently. Compare PreviousGauge and Gauge as well as PreviousApplied and Applied. A distribution update suppresses the interval's weekly estimates, including a repeated application with identical endpoint weights. In the Phoenix replay the gauge had reached period 215 by height 24,185,523. All four staking contracts applied their new distributions at 24,185,524. The parser now includes asset/set_asset_reward_distribution. Use a fresh shadow replay for intervals indexed before this parser change. Rebuilding a report reads its already projected flows.

Before switching any consumer, compare price assumptions, budgets and period boundaries against the published documents. This field has its own contract and does not automatically replace the published documents.

### Rolling shadow baselines

Run the two phases of `tla-baselines` sequentially with a fresh shared plan path.
The Phoenix archive writer runs `-prepare -rpc URL -lcd URL -plan FILE` and the
projection role runs `-lcd URL -plan FILE`. Both read their own DATABASE_URL.
Use an archive-capable LCD and prevent overlapping runs. Each run handles the
newest closed report still missing a 30 or 90 day reference. Repeat to drain
older reports. Once regular checkpoints cover a window they take over naturally.

The first phase searches by header time, never selecting a block after the
target, and invokes archive fill for at most two individual blocks in Phoenix
incarnation 1. The second rejects incomplete state or mismatched headers.
The plan contains no credentials. Retries reuse already committed references
within the report's two-hour lookback. Rebuilding a report does not advance
the live cursor or imply continuous coverage of historical claims and flows.
An asset absent from a historical registry remains a gap, never a zero.
