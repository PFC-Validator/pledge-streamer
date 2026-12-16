#!/bin/sh
# Run from the pledge-streamer repository root.
set -eu
mkdir -p bin
GOOS=wasip1 GOARCH=wasm CGO_ENABLED=0 go build -trimpath \
  -ldflags="-s -w" -buildmode=c-shared -o bin/burst.wasm ./examples/failure-burst
sum=$(shasum -a 256 bin/burst.wasm)
jq -n --arg path "$PWD/bin/burst.wasm" --arg sha "${sum%% *}" \
  '{schema:1,lane:"phoenix-1",chain_id:"phoenix-1",incarnation:1,
    primary:"burst",modules:[{name:"burst",version:1,stream:"block",
    path:$path,sha256:$sha}]}' > bin/burst.json
