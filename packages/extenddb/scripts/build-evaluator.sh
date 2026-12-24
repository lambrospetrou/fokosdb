#!/usr/bin/env bash
# Builds the evaluator into bridge/src/evaluator.wasm.
set -euo pipefail
cd "$(dirname "$0")/.."
target=wasm32-unknown-unknown
cargo build --locked --profile wasm --target "$target" -p fokosdb-extenddb-evaluator
dir=$(cargo metadata --locked --format-version 1 --no-deps | node -p 'JSON.parse(require("fs").readFileSync(0)).target_directory')
cp "$dir/$target/wasm/fokosdb_extenddb_evaluator.wasm" bridge/src/evaluator.wasm
