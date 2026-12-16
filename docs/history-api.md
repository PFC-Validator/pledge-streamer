# Historical GraphQL queries

The archive serves these queries on `/graphql` for one configured chain incarnation. They are available in both the historical and live schemas. Existing top-level message queries retain their original meaning.

Use inclusive, positive heights and fixed filters. Pages are newest first. The default limit is 20 and the maximum is 100. Pass a nonempty `next` back as `before` until `next` is empty. Each page has its own database snapshot. If any page has `complete: false`, treat counts as partial and restart the report after the missing data has arrived. Use smaller windows if a large query exceeds the five-second database timeout.

## Find direct and delegated votes

```graphql
query Votes($lo: Int!, $hi: Int!, $proposal: String!, $before: String) {
  messageHistory(minHeight: $lo, maxHeight: $hi, proposalId: $proposal,
                 success: true, before: $before) {
    complete
    items { height txHash txIndex ordinal path grantees typeUrl sender body }
    next
  }
}
```

`path: [2, 0]` means the first child of the third top-level message. `grantees` lists enclosing Cosmos authz `MsgExec` grantees from outermost to innermost. `sender` on a vote is the voter. Filter by `grantee` to find messages authorized through that address at any level, or use `nested: true` to exclude top-level messages. A successful transaction can include several votes, including changes to a previous vote. Count the latest successful vote per voter for a final-vote report.

`ordinal` is the zero-based position in a preorder traversal of each transaction. The API also accepts `typeUrl`, `sender` and `contract`. Omitting `success` includes failed transactions. Their messages describe attempts and some may never have run. The decoder follows authz dispatch only. Governance proposal contents and contract-generated submessages do not create additional message rows.

`body` is a JSON string where decoded. Vote options are numeric and weighted options use decimal strings. The decoder also recognizes bank sends and Wasm executions. Unknown types retain their type URL and the archive retains the original transaction bytes. Completeness measures indexed heights and traversal, independent of type-specific body support. Malformed envelopes, incomplete authz traversal or exceeding eight path levels or 1,024 messages per transaction mark the range incomplete.

## Match attributes on one contract event

```graphql
query Rewards($hub: String!, $lo: Int!, $hi: Int!, $before: String) {
  contractEventHistory(contract: $hub, minHeight: $lo, maxHeight: $hi,
    attributes: [{key: "action", value: "claim_rewards"},
                 {key: "action", value: "deposit"}], before: $before) {
    complete
    items { height txHash txIndex eventIndex contract type attributes { key value } }
    next
  }
}
```

All supplied pairs must occur on the **same event**. Up to 16 exact pairs are supported, with an optional `type` filter. Matching tests presence. Repeating an identical filter does not require two occurrences. The returned array preserves attribute order and duplicates.

The projection includes events with an unambiguous `_contract_address` from successful transactions and block finalization. Finalization uses `txIndex: -1` and an empty transaction hash. Event indexes refer to the source event array. Attribute values use the archived representation. PostgreSQL indexes the address and height and uses a GIN index for attribute containment. `complete` requires continuous indexed block coverage.

## Read a store at a committed height

```graphql
query State($profile: String!, $store: String!, $key: String!, $lo: Int!, $hi: Int!) {
  stateCoverage(profile: $profile, minHeight: $lo, maxHeight: $hi) {
    items { profile startHeight endHeight }
    next
  }
  stateChanges(profile: $profile, store: $store, key: $key,
               minHeight: $lo, maxHeight: $hi) {
    complete
    items { height blockHash index key value deleted }
    next
  }
  stateAt(profile: $profile, store: $store, key: $key, height: $hi) {
    height blockHash status observedHeight value
  }
}
```

Use standard padded base64 for keys and values. Key filters accept up to 8,192 decoded bytes. Omit `key` on `stateChanges` for every captured write to the store. Journal indexes refer to the supplied order. A reader may coalesce repeated writes to the same key within a block. This is post-commit state.

Omit `profile` on `stateCoverage` to discover available profiles. Ranges are clipped to the requested window. A profile must describe a fixed selection of stores. Verify that selection in the reader configuration. `stateChanges.complete` means every height has a hash-matching journal for that profile. A journal can be empty. It does not establish that the profile watches a particular store.

| Status | Meaning |
| --- | --- |
| `PRESENT` | The last known value is valid through the requested height. An empty string is a valid empty value. |
| `DELETED` | A deletion or explicit snapshot absence is still valid. |
| `UNKNOWN` | No retained write or snapshot entry establishes this key. |
| `CAPTURE_GAP` | A missing journal prevents a reliable answer. |
| `MISSING_BLOCK` | The requested block is outside the retained archive or has yet to arrive. |

Only `PRESENT` returns a value. A later observation of the key can establish its state again after a gap. A journal write takes precedence over a snapshot at the same height.

### Supply trusted state

The worker uses the reader's existing change feed. An embedded host may also seed selected keys from a trusted post-commit snapshot and supply journal batches through the Go archive handle.

```go
keys := []archive.StateRecord{{Store: "bank", Key: key, Value: value}}
if err := a.SeedState(ctx, height, blockHash, appHash, profile, keys); err != nil {
    return err
}
// The next height was captured with no writes to the selected stores.
return a.CaptureState(ctx, height+1, nextBlockHash, nextAppHash, profile, []archive.StateRecord{})
```

Import the corresponding blocks first. Supply the 32-byte block hash and the post-commit application hash from the result at that height. Streamer checks both against the archive. The host is responsible for authenticating snapshot contents and journal completeness. Streamer does not verify per-key Merkle proofs. Use `Delete: true` for a known absence. Unlisted snapshot keys stay unknown.

Send a complete, ordered batch for each captured height, including a non-nil empty slice for a verified quiet block. Leave missing heights unreported. A new store set needs a new profile. Identical retries are safe and conflicting retries fail. Snapshot keys can be supplied in chunks. The journal requires a single batch per profile and height, with a maximum of 100,000 records and an 8 MiB budget including record overhead. Ordinary block replay cannot recover historical store values that nobody captured.

## Upgrade an archive

1. Test on a restored copy, take a backup and schedule the migration. Schema 3 builds indexes over existing blocks and any existing change journal in a transaction. Measure lock duration, free space and replay throughput before production use.
2. Coordinate the worker, embedded writers, API, retention tool and any handoff tools that check schema versions. Older writers reject schema 3 on open. Stop incompatible processes before migrating. Rollback requires restoring a compatible backup.
3. Start the upgraded worker or call `archive.Open` to migrate. Check that read-only API roles can select the new tables. The migration adds monthly partitions for existing months. New blocks receive their message and event rows atomically.
4. The running worker replays retained blocks in batches of 32, newest first. A fill-only job skips the background replay. Embedded hosts can call `a.IndexHistory(ctx, 32)` until it returns zero, handling any errors before continuing. Replay uses archived transaction bytes and block results and leaves the live cursor alone.
5. Check `complete` for the report windows and inspect state coverage separately. The migration enables no new reader stores. Monthly retention removes message paths, events and baselines with their blocks. The retention tool prunes expired journal rows. Seed a more recent baseline before an older one expires if long-lived keys must remain queryable.

See [token metadata](token-metadata.md) for exact-denom and CW20 lookups from a pinned local snapshot.
