#!/usr/bin/env bash
# Starts 5 nodes on this computer, on ports 9001 to 9005. Ctrl-C stops them.
# Data is kept in ./data, or in $DATA.
set -euo pipefail
cd "$(dirname "$0")"

data=${DATA:-data}
mkdir -p "$data" bin
go build -o bin/ledgerd ./cmd/ledgerd

peers=
for id in 1 2 3 4 5; do peers+="${peers:+,}$id=127.0.0.1:$((9000 + id))"; done

pids=()
trap 'kill "${pids[@]}" 2>/dev/null || true' EXIT
trap 'exit 0' INT TERM
for id in 1 2 3 4 5; do
  bin/ledgerd -id "$id" -peers "$peers" -data "$data/node$id" &
  pids+=("$!")
done
wait
