#!/bin/sh
set -eu
cd "$(dirname "$0")"
export GOWORK=off
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
cp go.mod "$tmp/host.mod"
cp go.sum "$tmp/host.sum"
tm=$(go list -mod=readonly -m -f '{{.Dir}}' github.com/tendermint/tendermint)
cp -R "$tm" "$tmp/tendermint"
chmod -R u+w "$tmp/tendermint"
git -C "$tmp/tendermint" apply "$PWD/vote-hook.patch"
go mod edit -modfile="$tmp/host.mod" -replace="github.com/tendermint/tendermint=$tmp/tendermint"
go test -race -count=1 -mod=readonly -modfile="$tmp/host.mod" -tags=votehook ./...
