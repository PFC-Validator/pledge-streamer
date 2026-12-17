# CometBFT 1 vote observer

This standalone, receive-only adapter adds authenticated vote sources when a matching node cannot be instrumented. Run it alongside the synced chain application, in the same network namespace. It has an ephemeral P2P identity, no signing or transaction interface, and no need for access to the node home or keys. It cannot see which peers delivered votes to the application.

Build from this directory with Go 1.27.4 or later.

    go test -race ./...
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o vote-observer .
    docker build --platform linux/amd64 -t vote-observer .
    docker run --network container:node vote-observer -chain example-1 -slug example -lcd-port 1317

The local Comet RPC (default 26657) supplies node status, peer candidates and the full validator set at H+1. An optional `-addrbook` path accepts a read-only snapshot of the local Comet address book. Mount only the address book file. When supplied, the observer prefers eligible public peers outside the node’s current connections. The optional local staking REST endpoint supplies labels only. Independent authenticated connections dial public socket addresses on the configured P2P port (default 26656), with bounded concurrency and retries. No inbound port or remote RPC is needed. The node must have a recent head, Comet 1 wire compatibility and Ed25519 consensus keys.

GET http://127.0.0.1:8802/vote_sources returns mode observer, observer_peers, network identity, committed height H and the shared validator rows. Only signed votes from open heights count. Verification uses the exact height, validator index, address, key and chain ID. The first forwarding peer for each new phase wins. Peer IDs identify relays only. The observer cannot route transactions. The endpoint returns 503 if the local head is unavailable or stale. A connected peer may send no votes. This is a sampled live feed, with bounded queues and no historical completeness guarantee. See periodic logs for fresh, verified, rejected and dropped counts.
