# IBC packet observer

For packet delivery see the separate [IBC relay worker](ibc-relay.md).

Enable this optional Go app on the existing committed block feed. No additional RPC connection, chain SDK, wallet, outbound relay or signer is required. It can run alongside a primary signal detector and Wasm generators.

Pass `--ibc-routes routes.json` to the Streamer CLI or set `reader.Config.IBCRoutes` when embedding. The routes file is an array with at most 64 entries. Supply the same route to both chains and verify its channel pair independently.

```json
[{"a":{"chain":"alpha-1","channel":"channel-1"},"b":{"chain":"beta-1","channel":"channel-9"}}]
```

Each chain and channel belongs to one route. Both directions are accepted. Omitting an endpoint's `port` selects `transfer`. To follow a CosmWasm channel, add the exact `wasm.<contract address>` port at each contract endpoint. The other endpoint may be a transfer module or a second contract. Configure both readers identically. The observer leaves application-defined acknowledgement outcomes unknown.

Use an isolated pair of observers for different incarnations that reuse a chain ID. Keep the reader private. Read `GET /ibc/observations` on each node's existing reader listener. No endpoint is registered by default.

The rolling window retains up to 2,048 observed commit times and 512 packet events per chain in memory. A restart clears it. Each event contains the original source and destination, decimal sequence string, height, local observation time and stage. The explicit acknowledgement outcome is success, error or unknown. No raw packet, transaction, acknowledgement text, memo or wallet address is returned. Failed transactions, fill frames and mempool traffic are excluded. Gaps, rejected frames and evictions are reported separately. Missing matches might be outside the observation window. An acknowledgement alone does not prove a successful transfer or a refund.

## Comparing two readers

Unmarshal the two responses as `ibc.Snapshot`. Call `ibc.Compare(route.A, route.B, a, b, time.Now(), 250*time.Millisecond)` and reverse both endpoints and snapshots for the opposite direction. Match by both chain IDs, both channels and packet sequence. Synchronize host clocks. Measured times run from locally observed send to observed receive or source acknowledgement. These measure end-to-end delivery across all relayers. They do not identify the submitting relayer. The app rejects stale snapshots and excludes inverted times from latency statistics.

The model waits for source height H+1, whose header contains the root for the send at H. It adds a configurable work allowance, waits for the first destination commit observed at or after that time and models inclusion in the following block. The margin is observed receive time minus modeled time. Missing adjacent observations cannot establish an advantage. A positive margin is an opportunity for further testing. The model does not fetch or check proofs, verify IBC clients, evaluate timeouts or connection delays, reserve fees or guarantee inclusion. The app never submits a transaction.
