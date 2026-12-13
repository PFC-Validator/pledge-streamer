# Oldest-first backfill

Use `--fill-oldest-first` with an explicit inclusive interval when RPCs are pruning old history. The default remains a single newest-first pass. For independent RPC budgets, replace all `--fallback-rpc` flags with one `--fallback-rpc-config /config/rpcs.json`. This sample uses illustrative hosts and height bounds.

```json
[
  {"url":"https://old.example.org","min_height":21786705,"requests_per_second":1,"max_in_flight":1},
  {"url":"https://middle.example.org","min_height":22638832,"requests_per_second":1,"max_in_flight":1},
  {"url":"https://recent.example.org","min_height":23700000,"requests_per_second":2,"max_in_flight":2}
]
```

Verify the lane anchor and both `/block` and `/block_results` at each provider's floor before rollout. Each endpoint must serve the same pinned anchor, even outside its configured data range. Optional `min_height` and `max_height` are inclusive. Zero or omitted bounds are open. Each entry requires a positive request rate and concurrency limit. Live and history share the same client and per-node budgets within one process. A block/result pair costs at least two requests. Separate processes have independent budgets.

For a native Phoenix worker with an anchor above 24,162,934, append these flags to its existing identity and database settings.

```sh
--fill-from 21786705 --fill-to 24163041 --fill-oldest-first \
  --historical-rpc-through 24162934 --fallback-rpc-config /config/rpcs.json
```

The example starts independent ascending ranges at 21,786,705, 22,638,832 and 23,700,000. The remaining heights from 24,162,935 use the native reader with normal pruning fallback. Only the explicit Phoenix interval can bypass the native reader. Omit the cutoff for Pledge. Standalone RPC mode requires RPC coverage throughout the requested interval. The worker rejects uncovered direct RPC intervals and plans exceeding 16 parallel ranges.

In oldest-first mode, continuous workers retry each failed range from stored coverage after 15 seconds, doubling up to five minutes. A fork conflict or expired month stops that range for investigation. `archive_worker_fill_error` stays set while any range is failed. Live health is independent. With `--fill-only` each range runs once, healthy ranges finish, and any failure returns a nonzero exit. Restart with the same bounds to fill gaps without advancing the live cursor.
