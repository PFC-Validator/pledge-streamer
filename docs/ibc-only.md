# IBC-only reader

Run `streamer-relay` with an `ibc_only` configuration to observe Cosmos SDK transfer channels without installing a chain application. This mode accepts CometBFT 0.38 block-sync peers and Cosmos SDK ICS-23 store proofs. Test compatibility with the actual chain, including any consensus changes. A Secret Network reader can follow public IBC state without an enclave or a paired SGX provider.

## Start a reader

Build from `apps/ibc/relay` with `CGO_ENABLED=0 go build -trimpath -o streamer-relay ./cmd/streamer-relay`. The Dockerfile consumes that binary. Run `./streamer-relay -config reader.json`. This example is a template. Replace the example hosts and both trust values before starting.

```json
{
  "chain_id": "secret-4",
  "local_rpc": "http://127.0.0.1:8871",
  "ibc_only": {
    "providers": ["https://rpc1.example.org", "https://rpc2.example.org"],
    "block_peers": ["<40 lowercase hex peer ID>@peer.example.org:26656"],
    "trusted_height": 0,
    "trusted_hash": "<64 hex characters of the trusted block ID>",
    "trust_seconds": 604800,
    "checkpoint": "/data/verified.json"
  },
  "routes": [
    {"a":{"chain":"secret-4","channel":"channel-16"},
     "b":{"chain":"phoenix-1","channel":"channel-3"}}
  ]
}
```

Choose a recent trusted block height and block hash from an independent authenticated source. For example, verify a signed header update against an active counterparty ICS-07 client. The hash is the block ID. Set a trust period shorter than the chain's unbonding period. The checkpoint parent directory must be durable, writable and private to one worker. Preserve the initial pin across restarts. If trust expires, re-establish a trusted pin and use a new checkpoint file. An incompatible or corrupt checkpoint stops the reader.

## Data and trust

* P2P connections authenticate the configured peer ID and check the network and block protocol. The reader requests announced blocks over the block-sync channel. It checks the block body and matches its header to a verified commit. It has no inbound P2P listener. An empty peer list enables RPC polling alone.
* RPC providers supply commits, validator pages, transaction results and IBC proofs. The reader verifies the pinned commit, checks validator-set hashes, and applies CometBFT light verification to subsequent headers. A large initial validator change can require a newer trusted pin. If a provider fails a check the reader tries the next provider. Multiple providers improve availability. They do not constitute independent fork detection.
* On first boot the reader moves from the pin to the current tip. It then processes results in height order, including after a restart. It checks the deterministic transaction results for H−1 against header H. Event attributes are hints. For sends and written acknowledgements the reader attempts up to 16 packet proofs per block. A hint may remain unproven, for example when a commitment has already been removed. The receiving relay must independently verify any packet it acts on.
* The reader checks each configured ICS-20 channel, connection and counterparty client identity on startup, provider change and every ten heights. It checks the requested key and store height and verifies membership or absence against the signed app hash. Path checks do not establish a counterparty's current client freshness, availability or relayer funding.
* A single atomic checkpoint stores the latest verified header and a bounded observation window. There is no application database. The in-memory header window starts afresh on restart. Older proof requests outside it are unavailable.

## Before a transfer channel exists

To follow a chain such as the Cosmos Hub testnet (`provider`) while the channel is being arranged, set `ibc_only.await_channel` to `true` and use `"routes": []`. Keep the same verified block pin, provider, block peer and durable checkpoint settings. The reader checks the ICS-23 membership proof for `nextChannelSequence` at H−1 against signed header H. The counter can be zero and must be an eight-byte unsigned integer. A missing or invalid proof prevents initial readiness. Check `next_channel_sequence`, `verified_store_height` and `verified_height` on `/status`.

This mode observes heights only. It cannot create a client, reserve an identifier, sign, or move tokens. When both channel ends are open, replace the empty route list with the confirmed chain, port and channel pairing for ICS-20 transfer, then remove `await_channel` and restart. Verify `verified_paths` before relying on the packet feed. Use a separate execution worker for any packet delivery. The channel counter is a point-in-time observation and must never be used to infer a route.

## Proof-only sampling

When a provider discards finalized transaction results, set `ibc_only.proof_only` to `true` and use a separate checkpoint file. This opt-in mode verifies signed headers and periodically checks configured channel paths or the allocation counter. It can jump between verified headers and has no packet event cursor. The observations endpoint is unavailable and the status field `proof_only` is true. Readiness covers header freshness and store checks only. Switching a checkpoint between sampling and continuous observation is rejected. Ordinary observation still requires transaction results and processes every height.

## Operations

Inspect `GET /status` for verified height, store proof height, provider, P2P counts, fallbacks, failed checks and proof counters. Counters start again on restart. `GET /readyz` returns 204 when all paths have recent proofs and the verified header is fresh. `GET /ibc/observations` returns the bounded packet and block feed. Use `-ready-url http://127.0.0.1:8871/readyz` for a local process probe.

The loopback JSON-RPC endpoint implements the relay's read-only peer API. An optional [relay mesh](ibc-relay.md) configuration exposes the same peer API over mutual TLS. Peer workers still require explicit channel configuration. This mode rejects a transaction account, signing and broadcast. It does not execute a private contract, simulate transactions or maintain a mempool. Configure transaction submission separately on an execution worker with its own local node and fee policy.
