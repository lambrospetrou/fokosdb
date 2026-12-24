#!/usr/bin/env bash
# Runs the Python suite of ExtendDB against a local bridge and a local server.
#
# Usage: conformance/run.sh <checkout of ExtendDB, at the version of Cargo.toml> [pytest arguments]
# The Python environment needs the packages of tests/python/README.md, and pytest-xdist.
set -euo pipefail
suite=$(cd "$1/tests/python" && pwd)
shift
cd "$(dirname "$0")/.."

bridge_port=8799
server_port=18802
work=$(mktemp -d)
mkdir "$work/home" "$work/server"

cargo build --locked -p extenddb-fokosdb --features dev-mode,memory
bash scripts/build-evaluator.sh
target=$(cargo metadata --locked --format-version 1 --no-deps | node -p 'JSON.parse(require("fs").readFileSync(0)).target_directory')

# Each program gets its own process group, because wrangler starts more processes.
set -m
pnpm exec wrangler dev --ip 127.0.0.1 --port "$bridge_port" --var BRIDGE_SECRET:local-secret \
	--persist-to "$work/state" --show-interactive-dev-session=false >"$work/bridge.log" 2>&1 </dev/null &
bridge=$!
(
	cd "$work/server"
	# The server reads the credentials file of the home directory, so it gets an empty one.
	export HOME="$work/home" NO_PROXY='*' FOKOSDB_BRIDGE_SECRET=local-secret EXTENDDB__SERVER__PORT="$server_port"
	export EXTENDDB__STORAGE__FOKOSDB__BRIDGE_URL="http://127.0.0.1:$bridge_port"
	exec "$target/debug/extenddb-fokosdb" serve --foreground
) >"$work/server.log" 2>&1 </dev/null &
server=$!
set +m
trap 'kill -- "-$server" "-$bridge" 2>/dev/null || true; echo "Logs: $work"' EXIT

for port in "$bridge_port" "$server_port"; do
	for _ in $(seq 60); do
		curl --noproxy '*' -s -o /dev/null "http://127.0.0.1:$port" && continue 2
		sleep 1
	done
	echo "nothing listens on port $port, see $work" >&2
	exit 1
done

(
	cd "$suite"
	# The credentials that a dev-mode server creates. ExtendDB documents them.
	export AWS_ACCESS_KEY_ID=AKIAIOSFODNN7EXAMPLE AWS_SECRET_ACCESS_KEY=wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY
	export AWS_DEFAULT_REGION=us-east-1 DYNAMODB_ENDPOINT="http://127.0.0.1:$server_port" NO_PROXY='*' PYTHONDONTWRITEBYTECODE=1
	python -m pytest -q -n 4 --dist loadfile -p no:cacheprovider --tb=short --junitxml="$work/report.xml" "$@"
) >"$work/pytest.log" 2>&1 || true
tail -n 1 "$work/pytest.log"
python conformance/check.py "$work/report.xml"
