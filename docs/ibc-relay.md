# Peer-to-peer classic IBC relay

Each chain has one Go worker beside its non-voting Streamer. A worker follows committed packet events from its own reader and from the two other workers. It only submits to its **local** chain. No coordinator, operator dashboard, public RPC, general WebSocket or shared transaction signer participates in the data path.

```mermaid
flowchart LR
  P[Phoenix reader] --- A[Phoenix worker]
  O[Osmosis reader] --- B[Osmosis worker]
  I[Injective node and reader] --- C[Injective worker]
  A <-->|mTLS reads| B
  B <-->|mTLS reads| C
  A <-->|mTLS reads| C
```

## Packet lifecycle

1. The destination worker sees a source send on the [observer](ibc.md) feed. It loads the original committed block results, recovers exact packet bytes and checks both channel ends and locally outstanding state. Both ends must be open, unordered and single-hop on zero-delay connections. Both port IDs must match the configured route and its counterparty. A transfer endpoint requires version `ics20-1`. A contract endpoint requires a nonempty negotiated version.
2. At source header H the worker requests the store proof at H-1. It obtains the trusted client and consensus state from the local chain. It verifies source headers, validator sets and time bounds, bisecting a long update if validator overlap is insufficient. It verifies the ICS-23 proof against that root before constructing a receive message.
3. The local worker prepends any needed Tendermint client updates to the packet transaction. In live mode it simulates twice, including with the quoted fee, and rejects non-success and redundant packet responses. The configured local signer receives a direct SignDoc. The worker verifies the signature before local CheckTx.
4. The original source worker watches the destination for a write acknowledgement and relays that proof back. This also handles error acknowledgements. An expired send requires a verified destination height or timestamp and a receipt non-membership proof. Timeout-on-close and ordered channels are outside this version.
5. Mempool acceptance is recorded separately from inclusion. The worker looks for the exact transaction hash and execution code in committed local blocks, serializing a single account until inclusion or expiry. Other relayers may win a race after simulation. A committed failure can still consume fees.

## Contract ports

The worker prepares receives, acknowledgements and timeouts for explicitly configured CosmWasm ports. It carries the original opaque packet and acknowledgement bytes. A contract can write its acknowledgement asynchronously. A receive receipt prevents a timeout even before that write. An ICS-20 transfer with a contract memo still uses transfer ports.

Use the same [endpoint definitions](ibc.md) for the observer and worker. Existing transfer routes need no changes. The portal wallet and channel administration tools remain transfer-only. Signing policy must separately authorize each exact route. Test both directions without signing first.

## Build and network configuration

Run from the repository root. This nested Go module isolates SDK dependencies from readers.

```sh
cd apps/ibc/relay
go test -race ./...
go build -trimpath -o /tmp/streamer-relay ./cmd/streamer-relay
/tmp/streamer-relay -config examples/phoenix-1.json
```

Install the certificate files and replace service names in each example before launching. All examples are **verification only**. Run one per chain. Configure the matching observer routes on the corresponding reader.

| Example | Private feed | Local Comet interface | Peer channels |
|---|---|---|---|
| [Phoenix](../apps/ibc/relay/examples/phoenix-1.json) | 8787 | 8871 | 1 to Osmosis, 255 to Injective |
| [Osmosis](../apps/ibc/relay/examples/osmosis-1.json) | 8791 | 8871 | 251 to Phoenix, 122 to Injective |
| [Injective](../apps/ibc/relay/examples/injective-1.json) | 8791 | 26657 | 151 to Phoenix, 8 to Osmosis |

The host starts `comet38.StartRelay(ctx, env, "127.0.0.1:8871", false)` for embedded Comet nodes. The last flag gates local broadcast and confirmation block reads. A colocated native daemon can use its loopback Comet listener. Retain block results, state versions and validator sets covering the trusted height and outstanding packet lifetime. An expired client, missing validators or a pruned packet block needs operator remediation. Workers do not autonomously renew idle clients or create channels.

The private peer listener on 8872 requires TLS 1.3 and mutual certificate verification. Issue a separate service certificate per worker with a matching DNS SAN and both client and server EKUs, using a dedicated private CA. Limit ingress to peer workloads. Authenticated peers can read observation windows, committed block results, headers, validator pages and IBC store proofs. Peers have no route to simulation, signing, arbitrary ABCI paths or submission. Keep the local reader and local Comet ports on loopback. The local node and its on-chain IBC client are trusted. Use a separate account for each chain.

To run the optional read-only check on forwarded ports, set `STREAMER_TEST_CHAIN`, `STREAMER_TEST_RPC` and `STREAMER_TEST_FEED` to a chain ID and two loopback HTTP origins. Run `go test -count=1 -v -run '^TestLocalReader$' .`. It checks both channels and, if a written acknowledgement is still in the window, verifies its commitment against a local header. This check does not exercise a funded transaction.

## Transaction policy

* Without `tx` the worker verifies and constructs messages only.
* For simulation supply `tx.chain_id`, `tx.address`, `tx.gas_price`, `tx.max_fee`, `tx.max_gas` and `tx.broadcast=false`. Supply compressed secp256k1 hex `tx.public_key` if the existing account has no on-chain key. Use native base denominations uluna, uosmo and inj. The gas limit is the simulated gas plus 25%, rounded up. Leave the signer unset.
* For real submission, configure `tx.broadcast=true`, absolute `tx.signer`, a persistent absolute `journal` file, and `max_attempts`. Enable the local submission interface and launch with `-broadcast`. The executable receives binary protobuf SignDoc bytes on stdin and returns exactly 64 low-S R||S bytes on stdout. It must independently enforce chain, signer, allowed messages, channels, spend and fee policy. Use SHA-256 on Phoenix and Osmosis, Keccak-256 on Injective. No mnemonic is accepted.
* One exclusive journal per account records a lifetime ceiling of 1 to 10,000 attempts. The fee ceiling is per attempt. A durable reservation happens before signing. A signer failure or ambiguous RPC response consumes that reservation. The worker never automatically signs the same action twice. On restart keep both the journal and its lock file. Review failures before authorizing any manual retry.

### Timeout recovery after pruning

The observer holds up to 2,048 block times and 512 events. The live signing journal reserves 4,096 slots for receives and acknowledgements combined. Each local transfer channel has a separate allowance for open sends. A full channel keeps its existing packets and cannot consume another channel’s allowance or the receive and acknowledgement slots. A background writer retrieves each observed outgoing transfer from local committed results, checks its outstanding commitment and saves the exact IBC packet under `<journal>.packets/`. This works even if the peer is offline. Receives and acknowledgements still use the normal peer evidence. Unsigned clients do not create a journal.

Set `"timeout_limits": {"channel-1": 1024, "channel-255": 2048}` in the worker configuration to override individual local channels. Values range from 1 to 4,096. The default of 4,096 preserves the former maximum for a single stalled route. It is provisional until operators measure peak open sends. Size each allowance for the peak outstanding count plus the sends expected during the longest peer outage to cover. Test beyond that fill time. A lower limit leaves existing jobs intact until they drain. Budget storage for the **sum** of the channel limits. At the default, each channel can add 264 MiB of packet records plus journal and filesystem overhead.

Scrape `GET /metrics` on the live worker's mutual TLS mesh with a trusted client certificate. Watch `streamer_ibc_queue_depth` by worker and kind (`recv`, `ack`, `timeout`). Alert before `streamer_ibc_timeout_depth` reaches `streamer_ibc_timeout_limit` for a local channel. The following metrics share the `streamer_ibc_timeout_` prefix.

| Metric | Meaning |
| --- | --- |
| `pending`, `first_pending_sequence` | Rejected sends still in the observer window and the first sequence awaiting retry. Zero means none. |
| `recovered_total` | Rejected sends subsequently admitted. A receipt or settlement observed before admission also clears the pending entry without counting a recovery. |
| `missing_total`, `first_missing_sequence` | Rejected sends that left the window without admission or observed settlement. The first sequence persists across restarts. Investigate increases against retained block results. A coverage gap alone cannot establish loss of funds. |

### Local relay latency

Run `go test -tags ibcsim -count=60 -v -run '^TestStreamerRoundTrip$' .` in `apps/ibc/relay`. The fixture checks the received balance and cleared commitment on in-memory chains. With the proof header already available, it times admission, message preparation and durable reservation up to the call into the test chain. Group `ready_to_sim_submit_us` by depth and action. Queue and reservation times are also logged separately.

The #57 comparison alternated builds in batches of 15 on one machine. Each cell gives **median / p95 milliseconds** over 60 actions, with p95 taken at rank 57. The 4,094-send case leaves the original worker two slots for a complete round trip. At 4,096 the original worker rejected the receive, so no acknowledgement followed. The optimized worker completed all 360 actions.

| Stalled sends | Action | Original `cad65f7` | Admission fix `eaf6a07` | Incremental journal |
| ---: | --- | ---: | ---: | ---: |
| 0 | Receive | 25.01 / 45.46 | 23.37 / 56.30 | 11.32 / 27.32 |
| 0 | Acknowledgement | 37.64 / 63.41 | 39.00 / 75.47 | 18.28 / 41.19 |
| 4,094 | Receive | 37.79 / 88.89 | 34.38 / 142.33 | 13.33 / 36.11 |
| 4,094 | Acknowledgement | 50.44 / 130.26 | 53.88 / 200.50 | 21.40 / 41.82 |
| 4,096 | Receive | Rejected | — | 16.69 / 27.71 |
| 4,096 | Acknowledgement | Unreached | — | 23.71 / 43.62 |

All four matched p95 values fell below 1.05 times the original at the same depth. The admission-only build was timed at the two comparable depths. Disk sync time varied across batches. These results exclude live signing, broadcast, background packet capture and periodic compaction. Repeat P1 on the target networks before claiming production latency.

### Signer journal upgrades and recovery

The worker still syncs each reservation before signing. An ordinary write appends one checksummed record and updates the file length stored in the header. The worker rebuilds the channel index on startup. Once changes reach 16 MiB, the next write replaces the journal with a full checkpoint using a synced temporary file, atomic rename and directory sync. Allow space for both files during compaction.

**Upgrade is one-way.** Stop the worker and take a consistent backup before upgrading. The first change to an existing JSON journal automatically writes the new versioned format at the same path. Older workers cannot open it. After any new signing activity, restoring the old JSON would lose reservations and could authorize duplicate signing.

If the stored length or a checksum disagrees with the file, the worker refuses to start. A crash during an unfinished write can cause this. Preserve the complete files and reconcile the account sequence, transactions and reservations before recovery. Never truncate the journal to make it load.

Keep the signer journal, lock and packet directory together on the same persistent volume. The directory is private (0700) and files are private (0600). The packets include addresses, values and memos. Restrict volume and backup access like the journal itself. Budget up to 66 KiB per packet plus filesystem overhead. Back up a consistent snapshot. Never clear reservations or copy a journal to another signer.

On restart, a saved packet replaces the historical send lookup. Its route, sequence and current source commitment must match. The worker still verifies the channel and client, destination expiry and a fresh non-receipt proof. Corrupt or mismatched packets cannot authorize signing. A timeout reservation survives an ambiguous broadcast. Terminal observations or confirmed completion retire the queued packet, and the writer removes obsolete files.

While capture is pending or the packet is absent, the worker can still use retained block results. Watch for `timeout packet recovery gap` and `outstanding relay queue is full`. Restore access to the original verified results before pruning if capture failed. A missing send outside the observer window, or a crash before the packet was saved followed by loss of the original results, can still require manual recovery. Keep other relayers available until route coverage and operations have been verified.

Run the offline recovery exercise from `apps/ibc/relay` with `GOWORK=off go test -tags ibcsim -count=1 -run '^TestPacketTimeoutRefund$' .`. The fixture reopens the journal, clears send history, tests a changed payload, submits the proven timeout to an in-memory IBC chain and checks the refund and cleared commitment.

## Pledge-2 standby

[The Pledge-2 profile](../apps/ibc/relay/examples/pledge-2.json) opens no listener and connects only to the local node. It deliberately selects no remote networks. The profile rejects a peer, route, signer, fee policy, journal, mesh configuration or broadcast flag. No transfer observer is needed.

Pledge-2 and Pledge-1 share the consensus chain ID `pledgeway-rehearsal-1`. Both Pledge-2 RPCs returned block hash `7D71FCA0F31F60412CB86F6CA2CE827ABEBBE191E42E3752652319CA7D9EECA6` at height 24185200 on December 14, 2026. The worker checks that checkpoint and verifies the next-channel sequence proof against the latest local committed header. The sequence is an allocation counter. It does not count usable paths.

Use the embedded `comet38.StartStandby` interface on numeric loopback. Keep the pinned block in local history. The one-shot command below checks the fork and proof. Omit the check flag for a check every 30 seconds. A mismatch stops the worker.

```sh
cd apps/ibc/relay
go run ./cmd/streamer-relay -config examples/pledge-2.json -check-standby
```

A new fork needs a separately verified checkpoint. Inherited Phoenix channel numbers do not establish a return path to this fork. Activating Pledge-2 later requires explicitly selected counterparties, matching clients on both ends, a reviewed channel allowlist and a separate execution policy. Never copy a Phoenix relay account or journal into a rehearsal.
