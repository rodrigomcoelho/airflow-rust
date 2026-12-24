#!/usr/bin/env bash
# All-native runtime: Rust scheduler publishes, Rust worker consumes, the bridge executes, the
# supervisor talks to the native Execution API and the native triggerer resumes deferrals. Only the
# REST front door stays the original.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh

BASE="${1:-http://localhost:8080}"
TOKEN="${2:-$(cat .dev-token)}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"

sh scripts/db-reset.sh >/dev/null

$COMPOSE stop airflow-scheduler airflow-worker airflow-triggerer >/dev/null 2>&1 || true
pkill -f "airflow-scheduler" 2>/dev/null || true
pkill -f "airflow-worker" 2>/dev/null || true
pkill -f "airflow-triggerer" 2>/dev/null || true
pkill -f "airflow-execution" 2>/dev/null || true

(sh scripts/run-rust-execution.sh > /tmp/all-native-execution.log 2>&1 &)
for _ in $(seq 1 30); do
  code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18093/execution/health || true)
  [ "$code" = "200" ] && break
  sleep 1
done
(sh scripts/run-rust-scheduler.sh > /tmp/all-native-scheduler.log 2>&1 &)
(RUST_WORKER_EXECUTION_URL="http://host.docker.internal:18093/execution/" \
  target/debug/airflow-worker > /tmp/all-native-worker.log 2>&1 &)
(sh scripts/run-rust-triggerer.sh > /tmp/all-native-triggerer.log 2>&1 &)

cleanup() {
  pkill -f "airflow-scheduler" 2>/dev/null || true
  pkill -f "airflow-worker" 2>/dev/null || true
  pkill -f "airflow-triggerer" 2>/dev/null || true
  pkill -f "airflow-execution" 2>/dev/null || true
  $COMPOSE start airflow-scheduler airflow-worker airflow-triggerer >/dev/null 2>&1 || true
}
trap cleanup EXIT
sleep 3

CANARY_SKIP_RESET=1 sh harness/canary/run.sh "$BASE" "$TOKEN"
