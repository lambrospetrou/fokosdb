#!/usr/bin/env bash
# Runs the benchmark scenarios one after the other, and writes one JSON file for each to $OUT.
# Storage is on tmpfs unless a scenario says otherwise, so the numbers show CPU cost, not disk syncs.
set -euo pipefail
cd "$(dirname "$0")/.."
OUT=${OUT:-/tmp/pubsub-bench}
SHM=${SHM:-/dev/shm}
mkdir -p "$OUT"
run() {
	local name=$1
	shift
	echo "== $name"
	node bench/bench.mjs --duration "${DURATION:-10}" --json "$OUT/$name.json" "$@" > /dev/null || echo "!! $name failed"
}
run single-1kb     --concurrency 64 --batch 1   --persist-dir "$SHM"
run batch100-1kb   --concurrency 16 --batch 100 --persist-dir "$SHM"
run batch100-mix   --concurrency 16 --batch 100 --sizes mix --persist-dir "$SHM"
run batch100-disk  --concurrency 16 --batch 100
run fanout-10-push --concurrency 8  --batch 100 --push 10 --persist-dir "$SHM"
run pull-1         --concurrency 16 --batch 100 --push 0 --pull 1 --pullers 8 --persist-dir "$SHM"
run scale-out      --concurrency 64 --batch 10  --n0 2 --overload-rps 50 --persist-dir "$SHM"
run slow-consumer  --concurrency 16 --batch 10  --cap 8 --consumer-delay 50 --persist-dir "$SHM"
