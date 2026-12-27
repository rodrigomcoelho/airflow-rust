#!/usr/bin/env bash
# Runs the canary against the reference REST API while the Python worker talks to the native
# Execution API served by the Rust front door on port 18093 (in-process routes, not the standalone
# binary).
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

BASE="${1:-http://localhost:8080}"
TOKEN="${2:-$(cat .dev-token)}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
FALLBACK_LOG="$(mktemp)"
FRONT=""

cleanup() {
  kill_own target/debug/run-original-stack
  if [ -n "$FRONT" ]; then wait "$FRONT" 2>/dev/null || true; fi
  rm -f "$FALLBACK_LOG"
  $COMPOSE up -d airflow-worker >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
(PORT=18093 RUST_FALLBACK_LOG="$FALLBACK_LOG" \
  RUST_ORIGINAL_COMMAND="python3 scripts/port-forward.py {port} 127.0.0.1 8080" \
  sh scripts/run-rust-server.sh > /tmp/execution.log 2>&1) &
FRONT=$!

for _ in $(seq 1 60); do
  code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18093/execution/health || true)
  [ "$code" = "200" ] && break
  sleep 1
done
if [ "$code" != "200" ]; then
  echo "the front door did not answer /execution/health" >&2
  tail -40 /tmp/execution.log >&2 || true
  exit 1
fi

$COMPOSE -f compose.execution.yaml up -d airflow-worker >/dev/null
CANARY_SKIP_RESET=1 sh harness/canary/run.sh "$BASE" "$TOKEN"

if grep -q ' /execution/' "$FALLBACK_LOG"; then
  echo "execution requests reached the Python fallback:" >&2
  grep ' /execution/' "$FALLBACK_LOG" >&2
  exit 1
fi
