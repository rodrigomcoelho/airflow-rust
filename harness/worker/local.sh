#!/usr/bin/env bash
# Production shape of the worker: the Python bridge runs in the worker's own namespace
# (`RUST_WORKER_PYTHON`) instead of a one-off container, and the supervisor talks to the native
# Execution API. `unixname` is the host user here, so both sides are masked for the diff.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh

BASE="${1:-http://localhost:8080}"
TOKEN="${2:-$(cat .dev-token)}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
HOME_DIR="$(mktemp -d)"

sh scripts/db-reset.sh >/dev/null
pkill -f airflow-execution 2>/dev/null || true
pkill -f "target/debug/airflow-worker" 2>/dev/null || true
$COMPOSE stop airflow-worker >/dev/null 2>&1 || true
(sh scripts/run-rust-execution.sh > /tmp/worker-local-execution.log 2>&1 &)
for _ in $(seq 1 30); do
  curl -s -o /dev/null -m 1 http://localhost:18093/execution/health && break
  sleep 1
done

(AIRFLOW_HOME="$HOME_DIR" \
  AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" \
  AIRFLOW__LOGGING__BASE_LOG_FOLDER="$HOME_DIR/logs" \
  AIRFLOW__CORE__EXECUTION_API_SERVER_URL="http://localhost:18093/execution/" \
  RUST_WORKER_PYTHON="$PWD/.venv/bin/python" \
  RUST_WORKER_EXECUTION_URL="http://localhost:18093/execution/" \
  target/debug/airflow-worker > /tmp/worker-local.log 2>&1 &)
cleanup() {
  pkill -f "target/debug/airflow-worker" 2>/dev/null || true
  pkill -f airflow-execution 2>/dev/null || true
  $COMPOSE start airflow-worker >/dev/null 2>&1 || true
  rm -rf "$HOME_DIR"
}
trap cleanup EXIT
sleep 2

CANARY_SKIP_RESET=1 sh harness/canary/run.sh "$BASE" "$TOKEN" > /tmp/worker-local-canary.txt 2>/dev/null

mask() {
  sed -E 's/"unixname":"[^"]*"/"unixname":"<v>"/g' "$1"
}
mask harness/canary/expected.txt > /tmp/worker-local-expected.txt
mask /tmp/worker-local-canary.txt > /tmp/worker-local-actual.txt
diff -u /tmp/worker-local-expected.txt /tmp/worker-local-actual.txt && echo "LOCAL BRIDGE MATCHES"
