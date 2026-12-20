# Peer-to-peer ICS-20 relay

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

1. The destination worker sees a source send on the [observer](ibc.md) feed. It loads the original committed block results, recovers exact packet bytes and checks both channel ends and locally outstanding state. Both ends must be open, unordered, single-hop transfer ports on zero-delay connections.
2. At source header H the worker requests the store proof at H-1. It obtains the trusted client and consensus state from the local chain. It verifies source headers, validator sets and time bounds, bisecting a long update if validator overlap is insufficient. It verifies the ICS-23 proof against that root before constructing a receive message.
3. The local worker prepends any needed Tendermint client updates to the packet transaction. In live mode it simulates twice, including with the quoted fee, and rejects non-success and redundant packet responses. The configured local signer receives a direct SignDoc. The worker verifies the signature before local CheckTx.
4. The original source worker watches the destination for a write acknowledgement and relays that proof back. This also handles error acknowledgements. An expired send requires a verified destination height or timestamp and a receipt non-membership proof. Timeout-on-close and ordered channels are outside this version.
5. Mempool acceptance is recorded separately from inclusion. The worker looks for the exact transaction hash and execution code in committed local blocks, serializing a single account until inclusion or expiry. Other relayers may win a race after simulation. A committed failure can still consume fees.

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

### Block-level batching

Set `tx.batch_size` to a number from 2 through 16 in a worker profile to enable batching. Zero, one or an omitted field preserves single-packet operation. Start with unsigned simulation and check that the signer independently enforces the same policy before enabling live mode. The separate race probe still measures single packets.

A worker groups eligible receives and acknowledgements from the same peer block on one unordered transfer route. It waits for a header that commits the event block, without starting a collection timer. It reads the event block once, shares one verified client update sequence and checks a separate proof for every packet. Timeouts stay independent. A partial observer feed or the size cap can split a block across multiple transactions.

The transaction must fit 32 messages including updates, plus the configured gas and fee ceilings. Every packet response must succeed in simulation. Before reservation, a stale member or oversized transaction falls back to individual processing. In live mode the journal reserves all members together, counting each against any configured attempt limit. It records one hash before broadcast. A signer failure, ambiguous submission or chain rejection retains every reservation. A transaction outcome describes inclusion and execution. Check packet events for individual race winners.

Allow a pending batch to settle before rolling back to an older binary. Preserve the journal, lock and packet directory. Disabling batching leaves the new binary able to confirm an existing batch. No fee grant or automatic change to the fee payer is implied.

### Timeout recovery after pruning

The observer holds up to 2,048 block times and 512 events. A live source worker queues up to 4,096 outstanding jobs in its signing journal. A background writer retrieves each observed outgoing transfer from local committed results, checks its outstanding commitment and saves the exact IBC packet under `<journal>.packets/`. This works even if the peer is offline. Receives and acknowledgements still use the normal peer evidence. Unsigned clients do not create a journal.

Keep the JSON file, lock and packet directory together on the same persistent volume. The directory is private (0700) and files are private (0600). The packets include addresses, values and memos. Restrict volume and backup access like the journal itself. Budget up to 66 KiB per packet plus filesystem overhead. Back up a consistent snapshot. Never clear reservations or copy a journal to another signer.

On restart, a saved packet replaces the historical send lookup. Its route, sequence and current source commitment must match. The worker still verifies the channel and client, destination expiry and a fresh non-receipt proof. Corrupt or mismatched packets cannot authorize signing. A timeout reservation survives an ambiguous broadcast. Terminal observations or confirmed completion retire the queued packet, and the writer removes obsolete files.

Older journals load without conversion. While capture is pending or the packet is absent, the worker can still use retained block results. Watch for `timeout packet recovery gap` and `outstanding relay queue is full`. Restore access to the original verified results before pruning if capture failed. A missing send outside the observer window, or a crash before the packet was saved followed by loss of the original results, can still require manual recovery. Keep other relayers available until route coverage and operations have been verified.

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
