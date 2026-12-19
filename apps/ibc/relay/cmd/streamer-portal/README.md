# Streamer IBC Portal

[Install with Docker Compose](examples/README.md) or start a standalone demo in this directory.

```sh
GOWORK=off go run . -demo -listen 127.0.0.1:8908
```

Open [the portal](http://127.0.0.1:8908). The demo is synthetic and has signing disabled. For connected operation run one portal per environment. The portal needs no Meridian service, administrator session or relay wallet.

## Reading the dashboards and relayer leaderboard

Open **Dashboard** and choose **Chains** or **Routes**. Select a column to sort the observations. Open a chain to see its incoming and outgoing traffic. The arrows and counts show sends in the selected window. Animated dots indicate direction. Select a lane to inspect that route and channel, or a peer to open its dashboard. Use **Pause animation** for a static view. The diagram also follows the system preference for reduced motion.

Open **Leaderboard** to rank relayers by volume or latency. Each chain and route also has its own relayer leaderboard. Click a sequence number on a route to inspect receipt and acknowledgement independently.

| Measurement | Start | End | Chain credited |
| --- | --- | --- | --- |
| Receive | Send on A | Receive on B | B |
| Ack | Ack written on B | Ack on A | A |
| Round trip | Send on A | Ack on A | A |

Each leg counts in its completion window. Start events can fall before the window. Latency uses matched observations for the same channels and sequence, including application error acknowledgements. Missing or reversed timestamps produce no timed sample. A chain summary pools individual observations. P50 and P95 use nearest rank. A relayer receives credit only for an observed winning signer on that chain. The same operator can use different addresses.

The clocks belong to readers. Synchronize them. A result includes consensus and observation delay. It cannot tell you how long the signer took or how far a losing relayer was behind. Missing acknowledgements alone do not establish timeouts.

## Identifying active relayers

The software panel shows the share of attributed receive and acknowledgement legs in the current window. Select software to inspect where it ran. The classifier recognizes Hermes, Go relayer, Streamer and selected other labels. Ambiguous, missing or unrecognized software stays unknown. A memo is a self-reported label, not proof of ownership or a software attestation.

The active estimate counts each chain and signing address once and groups wallets that each use the same single distinctive memo. Wallets with conflicting distinctive labels, only a generic client string or no memo remain separate. The leaderboard can instead display exact trimmed memo groups or individual wallets. A wallet can appear in multiple memo rows. Race winners with a signer, transaction index and estimated commit time can extend the activity history beyond the reader window. These estimates never contribute to latency samples.

The bridge selects transactions by the retained winning height and index, checks the block against the local committed header and matches the packet, leg and signer. It reads transaction memos from relay batches only. Transfer memos and packet contents are excluded. For a reader without block access set an explicit HTTPS `bridge.execution_rpc`. Select a software label to see up to eight examples with signing chain and leg count. If a bridge explicitly enables `historical_memo_samples` and its local header is unavailable, it can show a separate public RPC sample from `execution_rpc` after matching the transaction index, signer, packet and channels. These samples never classify software, group wallets or replace verified memos. A missing sample does not imply an empty on-chain memo. The portal stores the matched label with the packet.

## Connected operation

The portal polls bounded Streamer observation and race feeds through dedicated mTLS bridges. Each bridge runs beside its reader. It exposes typed read operations for proof preparation and the configured feeds. Only loopback can use plain HTTP. Provision separate client and server identities. Keep the internal bridges private.

Use a unique chain ID and network slug per profile entry. Run forks sharing an ID in separate portal instances with separate history files. Leave an unsupported reader in the feeds list with an empty observations URL. Both embedded and external observers must supply the same observation schema. Check **Reader status** for mode, last block, gaps, rejected events and race feed coverage. The UI reports freshness separately from history coverage. The portal cannot backfill beyond a reader's retained window.

History retains up to seven days and 100,000 packets. Use a single writer per history file. The API returns the most recent 500 packets alongside full retained rollups. Do not infer total network volume from a partial feed.

| Endpoint | Purpose |
| --- | --- |
| GET /healthz | Process liveness |
| GET /api/config | Public wallet metadata and capabilities |
| GET /api/stats?window=1h | 24 buckets, rollups, attributed winners and recent packets. Also accepts 6h, 24h, 7d and optional source and destination IDs |
| GET /metrics | Prometheus window gauges |
| POST /api/recovery | Prepare unsigned receive, acknowledgement or timeout messages where supported |

Keplr or Leap signs in the browser. Transfers use the configured native asset. Contributions use a fixed public fee address. Only enable funding after verifying the recipient. Review channel mappings, fee settings, wallet compatibility and REST CORS before enabling public access. Recovery depends on available proofs, client state and retained heights. It can fail on pruned data. No portal endpoint signs or broadcasts on behalf of a user.

## Verification

```sh
GOWORK=off go test -race .
GOWORK=off go test -tags ibcsim .
node --test *_test.mjs
```

In the demo, sort receive latency and ack volume independently. Switch to a different percentile. Open a chain, select a route, reverse direction and inspect a sequence. Verify that demo transfers cannot be signed. With a connected test profile, interrupt one feed and confirm the chain stays visible with a warning and affected wallet actions are blocked.
