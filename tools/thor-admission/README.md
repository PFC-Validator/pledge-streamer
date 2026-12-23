# THORChain reader admission canary

This overlay applies only to the non-voting CometBFT 0.38.27 process in the
THORChain reader. It leaves the separate application container at its pinned
THORNode mainnet 3.22.3 digest and does not modify any validator. Do not use
the 3.22.2 source or the 3.22.0 public tag as a replacement for 3.22.3.

With adjacent Meridian and Streamer checkouts and the Go modules cached,
run `./check-comet` and then `./build-reader`. The latter extracts the exact
Meridian revision from the deployed base reader's Go build metadata, applies
the existing vote observer plus the admission patch in a scratch copy,
and runs the isolated official ABCI and restart tests before building a local
image. It does not publish or deploy. The official test runs without a network
on a disposable home. The optional MERIDIAN variable selects a checkout.
Use Go 1.27.5 to match the existing image.

* THOR_READER_NODE_KEY may be set to /data/home/config/observer_node_key.json
  when --home=/data/home. This opts into persisting the transport key. The
  reader previously generated an ephemeral key, so the first upgrade changes
  its public ID. Pin the new ID from the reader's local /status after starting.
  The key must be on the private home volume, owned by the process, mode 0600.
  A symlink, unusable existing key or unexpected path fails startup. The
  reader still rejects SignVote and SignProposal.
* THOR_ADMISSION_ADDR is disabled by default. Use 127.0.0.1:8824 for a
  loopback consumer. Only use :8824 behind a default-deny ingress policy
  allowing the single collector. The stream has no application authentication.
* GET /admissions accepts one NDJSON subscriber. A heartbeat is sent at
  connection and every ten seconds. A new process starts a new session.
  Reconnect on EOF or missing heartbeats. All events carry source, session,
  observed_at, sequence and cumulative ingress_dropped. A disconnected or
  slow consumer loses observations. No replay occurs on reconnect.
* Transaction records add height (current mempool height), hash (uppercase
  SHA-256), and tentative=true. The timestamp is captured immediately after
  successful first insertion into the local flood mempool. No payloads or
  account activity are exported. Timestamp accuracy across hosts depends
  on clock discipline. Relay timestamps and consensus commits have different
  semantics and should not be used in place of this event.

The hook uses a precomputed transaction key, one atomic counter increment,
an atomic pointer load and a nonblocking buffered channel on connected
admissions. Encoding and network writes run on the consumer goroutine. No
subscriber, queue overflow or a failed listener does not change CheckTx.
No log filter or debug logging is enabled. Test fixtures exercise admission,
duplicate suppression and a subsequent admission via a local mock ABCI.
