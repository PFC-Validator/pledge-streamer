# Install Streamer IBC

The relay and console build from this repository. Neither requires Meridian or Hermes. A console needs access to reader feeds. A worker also needs a synchronized reader and a mutually authenticated peer on the other chain. Running the binaries alone does not install a full node.

## Build and check locally

Use Git and the Go toolchain version in [the relay module](../apps/ibc/relay/go.mod). Keep the full checkout because this module references its parent. Start at the repository root.

```sh
cd apps/ibc/relay
export GOWORK=off
go build -trimpath -o ./bin/streamer-relay ./cmd/streamer-relay
go build -trimpath -o ./bin/streamer-ibc-admin ./cmd/streamer-ibc-admin
go test -tags ibcsim -count=1 -run '^Test(StreamerRoundTrip|PacketTimeoutRefund)$' .
```

The tests run an in-memory IBC round trip and verify that expired, unreceived transfers refund the sender. They use test accounts. A simulated route says nothing about which networks have signing workers in production.

## Monitor readers

Copy [the sample profile](../apps/ibc/relay/examples/admin.json) and replace the local ports with the ports of your readers or private forwards. Match network, chain ID, testnet flag, channel IDs and checkpoint to the actual node. In particular, do not combine two forks with a shared chain ID in one console. See [observer setup](ibc.md), [verified external readers](ibc-only.md) and [embedded testnets](ibc-embedded.md).

```sh
umask 077
mkdir -p "$HOME/.streamer-admin"
cp -n examples/admin.json "$HOME/.streamer-admin/admin.json"
# Edit the copy before starting the console.
./bin/streamer-ibc-admin -config "$HOME/.streamer-admin/admin.json" \
  -journal "$HOME/.streamer-admin/requests.json"
```

Open [the local console](http://127.0.0.1:8890/) and check both heights advance. A missing or stale reader cannot establish an empty backlog. A separate terminal can check the Prometheus endpoint.

```sh
curl -fsS http://127.0.0.1:8890/metrics | grep '^streamer_ibc_'
```

For Prometheus in the same network namespace, add this job under the existing scrape configuration.

```yaml
scrape_configs:
  - job_name: streamer-ibc-console
    static_configs:
      - targets: ['127.0.0.1:8890']
```

Keep the console private. Its [operator workflow](ibc-admin.md) includes request creation and cancellation. Do not publish the HTTP listener, signer socket, journal, worker peer API or full packet history. For a public status page, export only selected aggregate series from your metrics collector. This package does not include a browser wallet or public transaction submission service.

## Verify one path

For example, use the Phoenix and Osmosis examples under `examples/`. On **both** ends, retain only the matching route and peer. Verify the local channel and counterparty on chain. Put the local end in `a` and the remote end in `b`. Start with no `tx` or `race` section.

1. Enable the matching transfer routes on both readers. Check local feed and Comet ports against [the host table](ibc-relay.md). Confirm fresh blocks, queryable block results and proof retention. A checkpoint from another network is unsafe.
2. Issue a separate certificate per worker from a dedicated CA. Include its service DNS name in the SAN and both clientAuth and serverAuth usages. Mount the CA certificate, worker certificate and private key at the paths in `mesh`. Keep the CA private key offline. Restrict the mesh ports to the peer workers.
3. Point each peer URL at the other worker's HTTPS host and explicit port. Launch each worker with its own local file, for example `./bin/streamer-relay -config /etc/relay/worker.json`. Check both logs for verified paths. A missing chain, expired client or incompatible connection needs investigation before simulation.
4. To simulate, follow [transaction policy](ibc-relay.md#transaction-policy). Use your own existing public fee address, correct denomination and gas policy. Omit the signer, keep `tx.broadcast` false and leave off the broadcast flag. Supply `tx.public_key` if the account has no on-chain public key.

## Compare unsigned receives and acknowledgements

For one oriented pair and one peer per worker, add a top-level section like this. Give the worker a writable persistent directory. The trial gas must be positive and within the configured maximum.

```json
{"race":{"file":"/var/lib/streamer/pair.json","gas":1200000,"listen":"127.0.0.1:8883"}}
```

The default listener is 127.0.0.1:8873. Give each co-located pair its own history file, loopback port and peer listener. Scrape the worker from the same network namespace. Assign a distinct pair label to each target.

```yaml
scrape_configs:
  - job_name: streamer-ibc-races
    static_configs:
      - targets: ['127.0.0.1:8883']
        labels: {pair: osmosis-phoenix}
```

Check `/races` locally for the unsigned report and `/metrics` for bounded window gauges. Check the scrape target's `up` and two fresh `streamer_ibc_race_feed_fresh` series before interpreting counts. The receive runs on the destination and the acknowledgement on the sender chain. Filter by `worker`, `pair` and `leg` (`recv` or `ack`).

- `streamer_ibc_race_window_rows`, `_failed` and `_samples` describe up to 1,024 retained rows per worker. A successful timed simulation contributes one sample.
- `streamer_ibc_race_proof_to_simulation_p95_seconds` measures observed proof header to simulation readiness. It is absent when there are no samples.
- `streamer_ibc_race_window_signer_observed` counts rows with signer evidence. An observed signer can be another relayer. To claim a win match the outgoing hash with a committed successful packet event on the correct channel, sequence and leg.

Signing is a separate deployment decision. Read the [signer contract and journal requirements](ibc-relay.md#transaction-policy) before enabling it. Never use a validator key or share a fee account across independent signing workers.

### Run without a fee account

For a worker that only prepares and verifies messages, omit the entire `tx` section and set the following top-level field instead. This still requires local and remote readers, a single oriented route, mTLS and a writable history directory.

```json
{"race":{"verify_only":true,"file":"/var/lib/streamer/proofs.json","listen":"127.0.0.1:8883"}}
```

Successful preparations are recorded as `verified` and counted by `streamer_ibc_race_window_verified_only`. Such rows have no simulation, gas quote, readiness margin, signature or broadcast. A configured transaction account, gas budget or live flag is rejected in this mode.
