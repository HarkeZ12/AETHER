#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
root=$PWD
source_repo=${1:?Supply the path to the local raft-kv checkout}
pin=c11aa4782266a0b923cc6ff41a1d87c6ddc00061
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
git -C "$source_repo" archive "$pin" | tar -xC "$scratch"
mkdir -p bin
cd "$scratch"
export GOWORK=off GOPROXY=off
entry="$root/deploy/control/voter/main.go"
go vet "$entry"
CGO_ENABLED=0 go build -trimpath -o "$root/bin/aether-voter" "$entry"
