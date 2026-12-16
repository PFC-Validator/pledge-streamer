# Phoenix failure burst

A block generator counts nonzero transaction result codes. At least 10 results and a failure rate of 50% or higher produce one alert. The native Go consumer starts at the newest frame and long-polls for each following height. A busy bot alone could trigger this rule. Check the transactions before drawing conclusions about the network.

From the pledge-streamer root, with the Go version in go.mod, jq and shasum installed, run

```sh
go test -v ./examples/failure-burst
sh examples/failure-burst/build.sh
go build -o bin/streamer ./cmd/streamer
```

Set RPC to a trusted Terra Phoenix CometBFT origin, HEIGHT to a recent retained height and HASH to its independently verified 64-digit hexadecimal block ID. Stop any reader already using port 8798.

```sh
./bin/streamer --chain-id phoenix-1 --rpc "$RPC" \
  --anchor-height "$HEIGHT" --anchor-hash "$HASH" \
  --generators bin/burst.json
```

Once the reader has a fresh block, use another terminal in the same repository.

```sh
go run ./examples/failure-burst
```

For example, six failures in a ten-transaction block at height 43 print `phoenix-1 #43 failure_burst: 6/10 transactions failed`. Quiet blocks advance the cursor without printing an alert. A 204 means keep waiting. On a gap the watcher stops so you can check archive coverage before restarting at the latest frame. This live example has no durable cursor. Restarting may repeat the current alert.

Change rule.go and rule_test.go together. Rebuild with build.sh and restart the reader to load the new digest. The Wasm module only evaluates blocks. The native process owns HTTP and terminal output.
