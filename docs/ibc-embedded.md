# Embedded IBC testnets

Each non-voting Streamer node provides a private interface to its own application store, event bus, mempool and block store. The relay worker builds separately so it can use the same protocol across different chain SDK versions. It uses the matching testnet reader for every operation on an embedded chain. A stopped or stale host halts that chain’s relay work.

| Chain ID | Worker profile | Reader service and TLS SAN | Worker client directory | Loopback feed |
| --- | --- | --- | --- | --- |
| `pledgeway-rehearsal-1` | `pledge-2-embedded` | `pledge-2-native` | `/run/native` | 8873 |
| `provider` | `provider-embedded` | `provider-native` | `/run/native-provider` | 8871 |
| `osmo-test-5` | `osmo-test-5-embedded` | `osmo-test-5-native` | `/run/native-osmo-test-5` | 8872 |

## Host preparation

Call `comet38.ServePledge2` with slug `pledge-2` or `comet38.ServeTestnet` with the Provider or Osmosis chain ID. Pass the running Comet environment and the host TLS directory. Register the SDK transaction simulation service, retain ABCI responses and keep the trusted checkpoint and client update heights in the block store. Both the host and worker check the chain ID and hash at the pinned height. Pledge-1 and Pledge-2 share a chain ID, so the Pledge-2 reader also checks the slug and always requires the compiled fork checkpoint.

Provider and Osmosis default to the checkpoints in `apps/ibc/native/profile.go`. A state-synced host can start beyond that height. In that case verify a newer retained block hash using independent witnesses. Mount the same file on the host, preflight job and worker at `/run/anchors/<chain_id>.json`. For example, the original Provider pin is represented as follows.

```json
{"chain_id":"provider","height":20260101,"hash":"AA95386305EE0CE37F09608982CACDB454231B8A058E843078875EB4547A89DE"}
```

Use the block hash in uppercase hex, distinct from the app hash. While waiting for missing metadata the host rechecks this directory every three seconds. A malformed pin or conflicting header stops startup. Mount the whole directory for ConfigMap updates. Once the listener opens, restart the reader and worker together for any new pin.

On pruned Provider and Osmosis readers set `PLEDGE_IBC_ANCHOR_DIR` to an absolute writable directory on persistent node storage before pruning reaches the pin. The reader keeps the exact original signed header plus a continuity witness refreshed every five minutes. Restart checks the node public key, genesis fingerprint, configured checkpoint and a matching locally retained block. If the witness or identity is lost, mount a new independently verified retained checkpoint on reader and worker. Only the pinned header is cached. Client updates still require historical validator sets. Keep enough history for the daily refresh interval plus downtime.

Use a separate CA per chain. Mount `ca.crt`, `tls.crt` and `tls.key` at `/run/native` on each reader and at the corresponding worker client path. The client DNS SAN is `testnet-relay`. Limit TCP 8875 ingress to the worker and preflight job. Leaf certificates reload on fresh connections. Restart both workloads after CA rotation.

## Staged cutover

Run the respective check with only the worker certificate and checkpoint configuration mounted. It checks sync, chain identity, the validator set, block results and ICS-23 membership of the next channel sequence across two increasing heads. It does not sign a transaction.

```sh
testnetd -check-embedded
testnetd -check-embedded -chain provider
testnetd -check-embedded -chain osmo-test-5
```

A new snapshot can lack validator sets at the existing IBC client’s trusted height plus one. Before switching, compare each tracking client’s height with the retained validator history. A recent packet or routine refresh may already have advanced it. If necessary mount the new checkpoints on the **existing** worker and run that single worker with its light profiles and `-prime-clients`. The flag allows one early update attempt per directed path per process when the client is below a newer mounted checkpoint. It verifies the pinned header on the old source and uses the standard client update, signature and fee checks. It never primes from embedded sources or the compiled defaults. Normal scheduled maintenance continues. Without `-broadcast` the worker reports heights without submitting.

Check `ClientHeight` against `CutoverHeight` for each path in `127.0.0.1:8874/status`. Wait for a fresh scan reporting a client at or above each required height. Investigate pending receipts or errors before restarting. Remove `-prime-clients` after preparation.

After each check passes, replace just that chain’s worker profile. Provider and Osmosis can retain their previous light profiles until each is switched. The complete configuration is

```json
[
  {"chain_id":"pledgeway-rehearsal-1","profile":"pledge-2-embedded"},
  {"chain_id":"provider","profile":"provider-embedded"},
  {"chain_id":"osmo-test-5","profile":"osmo-test-5-embedded"}
]
```

Embedded profiles reject external providers, RPC endpoints and independent route or signer settings. Preserve the worker data and fee key volumes. Check `testnetd -ready` and all three local `/status` feeds for advancing verified heights, provider `embedded` and zero RPC fallback blocks. Roll back the image and configuration together if verification fails.

## Continuous operation

A pending authenticated request wakes on a Comet new-block event. The worker checks block H transaction results against H+1 and verifies store proofs against the corresponding app hash. On first start it reads up to 32 previous heights from the pin onward. Each chain has an independent durable observation journal. Recovery reconciles outstanding commitments. Missing events outside the retained window need operator recovery.

Three isolated fee signers enforce allowed messages, fee limits and channels. The host admits signed IBC maintenance envelopes through its local synchronous CheckTx callback. Confirmation scans the transaction validity window in the local block store without requiring a transaction index.
