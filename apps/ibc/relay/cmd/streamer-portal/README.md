# Streamer IBC Portal

[Install with Docker Compose](examples/README.md) or start a standalone demo in this directory.

```sh
GOWORK=off go run . -demo -listen 127.0.0.1:8908
```

Open [the portal](http://127.0.0.1:8908). The demo is synthetic and has signing disabled. For connected operation run one portal per environment. The portal needs no Meridian service, administrator session or relay wallet.

## Reading the dashboards and relayer leaderboard

Open **Dashboard** and choose **Chains** or **Routes**. Select a column to sort the observations. Open a chain to see its incoming and outgoing traffic. The arrows and counts show sends in the selected window. Animated dots indicate direction. Select a lane to inspect that route and channel, or a peer to open its dashboard. Use **Pause animation** for a static view. The diagram also follows the system preference for reduced motion.

Share a reader’s report at `/chains/<reader-slug>`. **Copy link** includes the window, scope, leg and sort order, for example `?window=6h&scope=contracts&leg=ack&sort=p50_ms`. Links show a rolling window. Receives count on the destination and ACKs on the source. Each software share includes unknown legs in its denominator. Timings compare observed packets and can reflect different traffic mixes.

**All channels** is the default. It lists both directions together, including channels where only the opposite leg was seen. Green rows identify configured Streamer relay endpoints. An unscored endpoint has no matched feed. Market share divides Streamer wins by all locally observed receives or ACKs across every port. Win rate uses only measured Streamer relay channels, including packets Streamer did not attempt. Both include unknown software. A dash means there is no denominator.

Filters narrow the software and channel breakdown while the two headline figures remain chain-wide. **Relay** selects configured Streamer endpoints on this chain. **Transfers** covers observed paths with two transfer ports, including transfers that invoke contracts through memos. **Contracts** covers a `wasm.` port at either end, including mixed transfer and contract channels. Observing a channel does not enable signing. Discovery gaps limit these broader counts.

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

The active estimate uses exact chain and address matches in the operator directory first. It groups unlisted wallets that each use the same single distinctive memo. Wallets with conflicting distinctive labels, only a generic client string or no memo remain separate. The leaderboard can instead display exact trimmed memo groups or individual wallets. A wallet can appear in multiple memo rows. Race winners with a signer, transaction index and estimated commit time can extend the activity history beyond the reader window. These estimates never contribute to latency samples.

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

## Passive route coverage

Use the observations from each connected reader to show additional classic IBC
ports and channel pairs in the route dashboard and chain maps. The updated
observer exposes GET /ibc/discovery?after=HEIGHT behind the private bridge.
It emits metadata for successful transactions and finalization events, never
the packet body. A reader without this endpoint stays visible as unsupported.
Full means both networks have readers. Check freshness and gaps separately.
A missing side has no receive or acknowledgement latency. Send to acknowledgement
can still be timed on one chain. Configured paths retain their existing counts,
wallet and race logic. Discovered paths cannot enable signing or transfers.

1. Upgrade the reader and portal bridge. For older embedded readers only,
   set `local_discovery: true` in the bridge to read committed block results
   from the explicitly configured loopback RPC. If an older bridge exposes only
   the mTLS peer methods, use `bridge_results: true` on its portal feed instead.
   These adapters use at most 32 recent heights per poll. Neither uses a public
   RPC. Prefer the direct endpoint to avoid fetching results twice.
2. Optionally generate labels with
   `python3 registry.py /path/to/chain-registry profile.json > labeled.json`.
   Review the diff, pin the registry revision and supply the labeled profile
   to the server. Only use mainnet mappings for the matching mainnet readers.
   For other environments supply reviewed counterparties keyed by local slug,
   both ports and both channel IDs. Empty mappings leave unknown peers visible.
   Registry names are hints. They do not verify the remote client.
3. Open `#overview/paths`, filter by coverage and inspect a chain's map.
   Check discovery height, status, gaps, rejected blocks and evictions in
   Reader status and /api/stats. The reader retains up to 1,024 passive events.
   The portal checkpoints a separate .discovery file beside its history every
   30 seconds. Retention is at most seven days, 100,000 packets and 4,096 paths.
   No history before observation is implied. Use distinct files per environment.

The chain dashboard counts each locally observed operation, including passive
discovery. Only matched timestamps contribute to latency. The overview latency
chart and packet explorer retain their configured route scope. The leaderboard,
chain and route pages credit signers across all observed routes, including
one-sided observations. Receive signers belong to the destination and ACK
signers to the source. A packet can contribute both legs.

The portal reads committed block results through each existing mTLS bridge.
It only requests heights with unresolved relays or retained clocks for a
cursor overrun. A worker per reader processes up to twelve heights per pass,
spacing requests by at least 250 ms and pausing two seconds between passes.
Missing results back off. The worker checks success, height, transaction,
message index, IBC action, both ports and channels, and packet sequence.
The sender comes from SDK events. This is reader-reported evidence, not an
independent signature check. A fee payer or transfer sender is insufficient.
Ambiguous outcomes remain uncredited. Only the winning race feed supplies
verified memo labels. A wallet without such a label has unknown software.

The discovery checkpoint preserves heights, signers and outstanding replay
work. A legacy timestamp can locate a candidate height only on a unique
exact clock match. Old observations outside the retained clock or result
window may stay unattributed. Reader status exposes those missing heights.
The Prometheus gauge streamer_portal_identified_legs counts attributed legs
by signing chain and direction. Compare with streamer_portal_window_packets
at chain scope for the same window.


Each identified counterparty appears once per map. Select a grouped direction
to filter its route table by peer. Unidentified endpoints stay separate by
their oriented port and channel pairs. Remote chain pages show only what their
monitored peers observed.

The portal serves original chain logos locally. The source revision, paths and
display names are in [web/registry.js](web/registry.js). The filenames use the
first 16 hexadecimal digits of each file's SHA-256 digest. Use a new filename
when updating a mark. Missing logos fall back to initials. Display metadata
does not define reader identities or authorize wallet routes.

For embedded readers a finite startup migration also looks for old legs without
a height. It uses retained clock pairs to choose candidate blocks and local
commit times to refine misses. It never assigns a signer based on time alone.
A successful matching relay message must have the same ports, channels,
direction and sequence. Each reader makes at most one historical request
per 300 ms with a three-second timeout and five candidate heights per group.
Pruned results and ambiguous events stay unknown. External readers use only
their retained verified clocks, with no unverified RPC fallback.

The bridge-results adapter replays a skipped range when a reader restarts,
including a 32-block lookback before a fresh reader window if the old cursor
already advanced. A missing local clock can use the authenticated H+1 commit
time for passive activity counts only. Such packets are labeled and excluded
from all latency samples. Verified external readers skip signer lookups beyond
their 2,048-block result window. An unrecoverable gap stays visible.

### Verified transaction memo collection

To cover both configured paths and discovered paths, set each private feed's
`memo_rpc` to an explicit HTTPS Comet RPC endpoint. The portal uses a separate
client with no bridge certificate and sends only heights or height ranges. This option
requires the mTLS observation bridge and an outbound allowlist for that provider.
Omit the setting to disable background collection for a feed. The dashboard
and its visitors cannot submit lookup work or select an RPC.

A successful local result supplies the transaction position and signer. The
portal checks the chain, height, local header hash and transaction data root,
then matches the exact receive or ACK, signer, ports, channels and sequence.
It retains the label or evidence state with the packet. It discards block bodies
and never displays packet data or nonempty memos from mixed transactions.
An unverified public sample cannot fill a missing local header.

For verified external feeds, opt in with `archive_signers: true` to recover
older legs beyond the reader ring and records that kept only their clock.
The provider must serve `blockchain`, `block` and `block_results`. One mTLS
commit anchors a backwards walk of up to 6,000 pages of 20 headers per pass.
Every header must match its successor's previous block hash. Only candidate
heights receive full lookups. The portal checks the transaction root at H
and deterministic results root at H+1, then requires a successful typed IBC
message response at the same index. A no-op, event sender or timestamp alone
cannot establish a signer. Legacy timestamps use the reader's H+1 clock.
Pruned or unsupported evidence stays unresolved.

Archive passes run only for outstanding records, with 30 minutes between
scans. Each feed can start one page per 250 ms and one block job per 350 ms,
with two block workers sharing the six process-wide slots. Each job uses
at most two public requests. Monitor `streamer_portal_archive_*` for local
anchors, page attempts, block jobs, failed jobs, credited signers and labels.
Embedded feeds use a bounded search near the local clock with exact results.

For live memo collection the newest eligible heights run first. One job can cover many legs. Each feed
starts at most one job per 400 ms with two in flight and a six-second deadline.
The process allows six concurrent jobs. Failed heights back off from one minute
to twelve hours. A new indexed leg costs one local commit read per height.
Older legs without an index can require one additional local results read.
The existing retention window, network slug and verified external reader
history bound the eligible records. Successes survive restarts.

The Unknown total includes missing evidence, verified empty memos, unrecognised
software and excluded text. Each classified software row reports `recovered_legs`
for labels supplied by this collector. Compare these with the same window's
signer denominator. The `streamer_portal_memo_*` metrics separate local header
and result calls, public block requests, matched legs and incomplete jobs.
Counters reset at portal restart. IDs prefixed with `candidate-` group explicitly
reviewed wallets provisionally. Candidate counts are separate from named
directory matches and never determine a transaction's software.

### Comparing relay channels

The optional top-level `relay_channels` list selects the transfer channels
shown in the software leaderboard. Each item uses the same `a` and `b`
endpoints as `routes`. If only one endpoint relays, set `relay_on` to
its chain ID. Only receives on that end and acknowledgements on that end
are counted. An endpoint can appear once. Keep this list aligned with
the relay profiles. It describes current configuration, not historical
uptime. It never enables transfers, signing, or recovery.

The unfiltered stats response includes `relay_comparison` for profiles
with this list. Both reader identities and exact channel endpoints must
match a full route to contribute. Unmatched pairs remain visible as
unmeasured. A measured pair can have no traffic. The channel selector
follows the original transfer direction even when comparing ACKs.

Each observed transfer receive counts once, regardless of application
outcome. ACKs are a separate population. Missing signers or inconclusive
memos count as Unknown. Latency percentiles pool individual timed legs
before the packet list is trimmed. Each software row describes packets
it won. Different traffic mixes can produce different medians and the
comparison cannot measure a losing broadcast's margin.
