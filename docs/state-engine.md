# One state engine for Cosmos hosts

A network selects a slug, consensus chain ID, incarnation and trusted checkpoint. Check the node against that checkpoint and reject voting hosts before serving data. Forks that share a chain ID need distinct slugs. Keep their node homes and archive lanes separate.

| Source | Application reads | Complete store changes |
| --- | --- | --- |
| CometBFT 0.38 with SDK store listeners | Local ABCI at the committed height | Selected stores, starting at the configured height |
| CometBFT or Tendermint with only query access | Local ABCI when the host permits it | Unsupported |
| External RPC reader | Verified block and execution results only | Unsupported |

The embedded adapters use the same `appviews.Observer` and `appviews.Watch`. Only a complete sample that still matches the local head is published. Missing events trigger another local read. A syncing host or a changed root clears the previous sample. The external reader uses the same block validation and archive contracts without claiming access to local stores or admissions.

## Attach a store listener

1. Resolve the selected keys in the host app. Reject unknown names. Open one `reader.Journal` per home and lane with `reader.OpenJournal`. Empty selection leaves the journal disabled.
2. Instantiate `comet38.Listener[*store.StoreKVPair]` with that journal. Register it through the host SDK streaming manager and add the selected keys to its commit store. Both SDK store module paths satisfy the same protobuf getter interface. No SDK dependency enters the core.
3. Optional local snapshot hooks invalidate before finalize and publish only after a successful commit handoff. Keep them bounded. Stop the node before closing the journal.
4. Use `comet38.ArchiveSource.Follow` for a local archive or `Register` for a separate worker. A local fill reads retained pairs only. Missing responses, root mismatches and queue exhaustion are gaps. An observed block with zero changes has an explicit empty list.

The journal preserves the sorted store profile and checkpoint directory. A restart replays outstanding files in height order. Both modes compare the journal against retained block IDs and application roots. A separate worker can retry delivery until the source reads the identical database row. Changing checkpoints within a lane requires independent continuity verification before attachment.

## External sources

Use `comet.Client.Stream` with the last durable `comet.Cursor` for a node that emits complete ABCI++ NewBlock frames. It verifies the configured endpoint, converts events to the block/result contract, and fills gaps only from configured endpoints. A missing application root or broken parent link stops delivery. An empty cursor starts at the next event. The existing `Watch` and `reader.Reader.Follow` path remains available for hosts that only supply height hints.

For a bounded window, `reader.OpenWindow` binds one database to a slug, chain ID, incarnation and checkpoint. It preserves the 2,048 original slots and adds a lane identity table on first open. An existing database without that table can only be adopted by its original chain-named lane at incarnation one. A restored cursor is a restart position. Consumers should report healthy only after new progress.
