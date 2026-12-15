# Streamer IBC operator console

Run one console for the fleet. Readers, signers and relay workers stay independent. Closing the console stops its monitoring and request intake. It does not stop a relay.

## Run locally

From the repository root, forward each configured reader listener to a private local port, then run the following commands.

```sh
cd apps/ibc/relay
go build -o /tmp/streamer-ibc-admin ./cmd/streamer-ibc-admin
mkdir -p -m 700 "$HOME/.streamer-admin"
/tmp/streamer-ibc-admin -config examples/admin.json -journal "$HOME/.streamer-admin/requests.json"
```

Visit http://127.0.0.1:8890 using the exact configured host and port. Keep this listener on loopback. The console trusts local users to view telemetry and create or cancel unsigned drafts. Restrict access to the operator and keep the journal and socket directories private. A public deployment would require an authenticated operator gateway and per-user authorization. The process holds an exclusive lock on its journal.

The sample profile maps seven readers to local ports 18910 through 18916. Change these to match the deployment. It contains no signers and cannot spend fees.

- `observer` reads the native Streamer observation window.
- `ibc-only` reads that window and the verified header, proof height and P2P counters.
- `standby` checks the pinned Pledge-2 fork and an IBC store proof on its loopback Comet interface.
- `proof-only` shows no packet timings until the corresponding testnet reports a verified embedded feed.

`Testnet` separates testnet and mainnet routes. The profile permits one reader per chain ID. Never place two forks with the same consensus ID in the same profile. Check the Pledge-2 pin whenever the fork changes. The configuration controls the list of pairs eligible for opening a new path. Register completed channels with their confirmed IDs in the observer, relay and console configuration, then restart with the new profile.

## Interpret the data

The console refreshes observation windows approximately every six seconds. Channel scans run separately, with a 45-second pause between scans. Neither loop drives transaction delivery. `/metrics` exports Prometheus data on the same private port. Counters reset with the reader. Timing metrics describe all relayers based on matching events in two bounded reader windows. Absent samples have no measured latency. A model assuming 250 ms of work after the next header is a scheduling estimate only.

The channel scan uses the configured chain REST endpoints. It checks the transfer ports, identifiers, unordered ICS-20 version, zero delay, both connections, client chain IDs, and active status separately. A channel can be open with an expired client. REST results are observations at different heights and may lag. They never substitute for verified proofs at execution.

Each direction reads up to four pages of 50 packet commitments. Truncation or unknown evidence is flagged. A source commitment can be transient. Match against the destination's unreceived sequence query and stored acknowledgement hashes. When an ACK is absent for a received packet, investigate the application, any asynchronous processing and historical transaction results. Never infer timeout from a missing acknowledgement. An unreceived packet may still be deliverable.

## Operator actions

The interface follows the troubleshooting workflow in the [Hermes packet commands](https://hermes.informal.systems/documentation/commands/queries/packet.html). It does not run shell commands. A Hermes installation is not a compatible signer socket by itself.

| Request | Scope | Adapter checks |
|---|---|---|
| open | An allowed pair | Check for existing clients and paths. Create or resume the two clients, connection and unordered transfer handshake. |
| update | One active local client | Confirm the trusted consensus state and new headers. Reject frozen and expired clients. |
| recover | One exact outstanding sequence | Verify the original packet and commitment. Choose receipt on the destination or timeout on the source after expiry with proven non-receipt. |
| ack | One exact source sequence | Recover the ACK bytes and verify them against the proved destination hash before signing on the source. |

Deliberately excluded operations include blanket clearing, private key management, client recovery by governance, channel closure, arbitrary messages, and transfers. The dashboard cannot restore a pruned packet body. A console draft does not reserve an ID or authorize a transaction.

## Execution adapter contract

This command implements the request side. Deploy a dedicated adapter for each chain before enabling execution. No live implementation or key is bundled. Give each adapter a distinct absolute Unix `Socket` and a positive `MaxFee` in base units in the network profile. The ceiling applies to the entire request on that chain, including retries and failed transactions. The operator cannot change it in the browser. The adapter must independently enforce that aggregate ceiling and any separate account policy. The console cannot enforce how an external signer spends funds.

Enable the approval path with `-operator-token-file` pointing to a private file with at least 32 random characters. Approval requires entering that token for the selected request. No token or key is stored by the browser application. Each draft has a ten-minute validity period. The server rechecks eligibility and the configured budgets before dispatch.

All calls are JSON POST requests over the configured Unix socket. See [requests.go](../apps/ibc/relay/cmd/streamer-ibc-admin/requests.go) for the wire types. Every request has the same immutable plan, the local chain ID in `Local`, and an `Idempotency-Key` matching `Plan.ID`. No arbitrary transaction bytes or destination URLs are accepted. The adapter must bind that ID to one plan durably, validate the local and peer chain identities and fork anchors, independently inspect state, simulate fees and serialize account sequences.

1. `/v1/ibc/prepare` must have no transaction side effects. Every participating adapter must return HTTP 200 with `ID`, `Chain`, and `State` equal to `ready` before execution.
2. `/v1/ibc/execute` requests asynchronous work. Return the same fields with state `pending`, `confirmed` or `failed`. The two adapters must coordinate the handshake or packet disposition. This is not an atomic cross-chain transaction. An interrupted dispatch can leave one chain ahead.
3. `/v1/ibc/status` reconciles the same ID without resending. Confirmation requires one or more 64-digit hex transaction IDs in `Hashes`. Check inclusion, result codes and the final state on-chain in the adapter. A hash or a successful CheckTx alone does not establish success.

An ambiguous dispatch remains in Reconciling until the operator requests status. Do not start another handshake to resolve an ambiguous request. Inspect both sides and the adapter journals first. The UI records adapter reports. It does not independently prove transaction inclusion.

## Pledge-2 testnet rehearsal

The sample console watches the two ICS-20 paths verified on 14 December 2026. The console has no signer. Each path passed a 1,000 uluna transfer from Pledge-2 and a return of the full voucher. Check the fork and the clients again before reuse.

| Pledge-2 client / connection / channel | Peer | Peer client / connection / channel |
| --- | --- | --- |
| 07-tendermint-439 / connection-452 / channel-632 | provider | 07-tendermint-481 / connection-331 / channel-614 |
| 07-tendermint-440 / connection-453 / channel-633 | osmo-test-5 | 07-tendermint-5303 / connection-4634 / channel-11873 |

The separate `streamer-ibc-testnet` command is a one-shot integration exercise. It reads signed headers, account state, transaction results and ICS-23 proofs via the pinned testnet Comet RPCs. A new journal starts a **new** client and channel handshake. Do not use an empty directory to manage the existing paths. It has no background refresh or automatic timeout recovery. The client tracking Osmosis has a three-day trusting period. The other three have fourteen days. Independently verify new trusted checkpoints when the compiled pins expire or become unavailable.

From `apps/ibc/relay`, use a private directory with `wallets.json` keyed by consensus chain ID (`pledgeway-rehearsal-1`, `provider`, `osmo-test-5`). Each entry needs `Address` and `PublicKey` (hex compressed secp256k1). Keep keys in dedicated external signers. Only public account information belongs in the file.

```sh
go run ./cmd/streamer-ibc-testnet -home "$HOME/.streamer/testnets" -peer provider -through roundtrip
```

The default simulates the first unfinished step. Select `clients`, `connection`, `channel` or `roundtrip` with `-through`. To execute an authorized rehearsal, add `-broadcast` and `-signer` with the absolute executable path. The signer consumes a protobuf SignDoc on stdin and returns a raw 64-byte signature on stdout. Independently enforce chain IDs, message types, recipient wallets, the 1,000-unit transfer limit and fee ceilings in the signer.

Retain the entire home directory across runs. The command locks the directory across both paths, records each signed hash before dispatch and resumes by checking that hash. After rejection or failed delivery, reconcile the hash, sequence and timeout on chain before archiving the failed step separately. Never discard an ambiguous receipt. After a transfer timeout, check receipts and commitments and relay the appropriate acknowledgement or timeout before further tests.

## Continuous testnet service

The sample profile reads the maintenance endpoint on loopback port 18917. Forward it to the worker's loopback port 8874. The three test observers are in the same process. Map local ports 18914, 18915 and 18916 to the worker's 8873 (Pledge-2), 8871 (Provider) and 8872 (Osmosis). The console has no signing keys. Its operator-request controls are independent of automatic relaying.

The overview separates two signals. **Channels** checks both on-chain clients through REST. **Auto relay** checks the worker's latest maintenance result for each direction, including the last successful update hash. A route can have two active clients while the worker needs fee funding or its reader has stopped. Open a route for the evidence on each end. Missing, partial and stale scans must be investigated before interpreting the pending count.

### Service boundaries

Build `./cmd/streamer-testnetd` from the relay module. Its Dockerfile expects the statically linked Linux binary named `testnetd` as build context. The image serves two roles.

- Run one `-signer <chain-id>` process for each testnet with its own empty, persistent, writable `/key` directory and a shared private Unix socket directory mounted at `/run/relay`. An empty key directory creates a new fee address. Store these volumes securely. Each signer restricts its chain, fee, gas, client IDs, channel pairs and message types. The allowed actions are update, receive, acknowledgement and timeout. There is no bank send or IBC transfer authority.
- Run one worker with `-config <file>`. Its configuration is a JSON array of three [reader profiles](ibc-embedded.md) with distinct local listeners and persistent checkpoints. Omit routes and let the service select its fixed testnet pairs. The Pledge-2 checkpoint must match the active rehearsal. The console detects embedded readers from a fresh status and observation feed. Add `-broadcast` and mount the socket directory read-only for live testnet use. Keep signer volumes out of the worker. Use one replica with a recreate rollout to serialize transactions and preserve the journals.

Verified block callbacks wake packet handling in-process. Embedded readers use their own chain state, events and mempool. During staged migration only the remaining light profiles use Comet RPCs. The old Osmosis proof-only profile checks outstanding commitments on verified headers because its provider prunes block results. A separate reconciliation loop retries interrupted work and checks the six client deadlines. The worker attempts the first refresh on startup when it has no receipt for that client, then refreshes after one third of the trusting period or one day, whichever comes first. Expired or frozen clients require operator intervention.

A successful initial update does not guarantee future fee coverage. Replenish each test wallet independently and monitor the last confirmed transaction. Recovery looks through at most 1,000 indexed transactions per channel and the first commitment query page. Larger backlogs and missing event history may need manual recovery. An external relayer can win a packet race on a shared channel. Confirm the signer of each packet transaction before attributing delivery to this worker.
