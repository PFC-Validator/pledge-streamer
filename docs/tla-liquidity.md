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

An archive-only reconstruction still needs a height-versioned registry of staking contracts and compounders, and complete history. Page contractEventHistory per contract and range through every cursor, require complete ranges, verify transaction success and deduplicate by height, transaction index and event index. Use stake, unstake and claim events for flows. Claims that lack a pool identifier remain wallet-level. Read the staking contract's direct balances at the same height as bank denom owners and total amp supply. Exclude the compounder's direct stake and distribute it once over amp holders in proportion to units held. Compare the sum with on-chain pool totals and report the residual. Historical holder snapshots require captured bank and Wasm state or a replay from a trusted checkpoint. Historical USD valuations and weekly reward rates need timestamped prices, pool reserves, LP supply and emission schedules. Retain the source timestamps and gaps when comparing periods. None of those missing inputs is inferred from today's balances.

## Browser access

The private cluster repository manages public preflight in `PFC/phoenix-reader/peer/archive/public-graphql/nginx.conf`. The gateway currently rejects OPTIONS and allows only its own origin or requests without Origin. Keep Streamer's same-origin checks in place. A separate gateway change should allow exactly `https://explorer.pfc.zone` in the existing origin map, return 204 only for that origin's OPTIONS preflight requesting POST with Content-Type, and send Access-Control-Allow-Origin for that exact origin plus Vary Origin on preflight and POST responses. Include Access-Control-Allow-Methods POST and Access-Control-Allow-Headers Content-Type on the preflight. Preserve the existing origin rejection, proxy header stripping and rate limits. Verify browser preflight and POST over the public hostname after that independent change.
