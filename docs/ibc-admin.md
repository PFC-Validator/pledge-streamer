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
- `proof-only` requires an explicitly configured proof-only reader. It has no packet timings.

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
