# Embedded Tendermint 0.34 reader

Use this adapter in a non-voting host running Tendermint 0.34.21. Build the host with the adapter and the Streamer core pinned to the **same revision**. The host owns P2P, block replay, its SDK and store, and must provide a non-signing identity. This adapter has no RPC client.

## Startup

After the host starts its Tendermint node, attach a reader with a trusted retained block ID. Check the hash against an independent source before provisioning. Use a different slug and checkpoint for each fork, even when chain IDs match.

```go
stop, err := tendermint34.Start(ctx, tmNode, tendermint34.Config{
    ChainID:      chainID,
    Slug:         slug,
    AnchorHeight: height,
    AnchorHash:   hashHex,
    OnCommit:     observeHead,
})
if err != nil {
    return err
}
defer stop() // call before stopping tmNode
```

Set `PLEDGE_STATE_VIEWS` to a read-only [view plan](../../docs/token-metadata.md) to serve cached observations on `127.0.0.1:8803/graphql`. An application with the Cosmos bank query module can supply named balances. Contract messages require a compatible CosmWasm module. The endpoint only accepts POST and cannot initiate node work. The `OnCommit func(appviews.Head)` hook is optional with a plan. Without a plan, enable vote sources or supply a committed-head hook. The state listener stays closed.

Startup fails if the anchor was pruned, the configured host and view plan disagree, or the identity appears in the previous, current or next validator set. During operation the adapter checks identity again, suppresses observations while syncing, and clears its cache if the head is older than 90 seconds or more than ten seconds ahead of local time.

## Delivery and verification

A buffered new-block subscription wakes a single worker. A five-second recovery check covers lost notifications. The callback receives the fresh committed head on startup and then increasing heights. Keep this callback short. Slow consumers can miss intermediate heads. State sampling issues local synchronous ABCI requests only for configured names and checks the returned height, block ID and application hash before publishing the complete set. The deadline is cooperative, so a long-running local ABCI call can delay the next sample.

The adapter exposes the current head and cached application views. It does not provide transaction replay, a historical archive, or mempool admissions. A missing observation is unknown. Compare the observed block hash with an independent node at the same height and the post-commit application hash with its next header before relying on the host.

Run `go vet ./...` and `go test -race ./...` from this directory.

## Vote sources

Apply vote-hook.patch to a disposable copy of Tendermint v0.34.21 and
select the copy in the host build. Set Config.VoteSources to true.
Startup fails if the hook is missing. The shared monitor exposes
GET /vote_sources on 127.0.0.1:8802. An accepted prevote or precommit
records its local forwarding peer, height, round and observation time.
The forwarding peer may be a relay. A signature in a committed block
cannot establish the forwarding peer. Local, replayed and duplicate
votes do not produce observations. Relay eligibility also requires a
fresh vote, a synchronized node and a connected, current mempool peer.
