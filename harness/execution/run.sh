#!/usr/bin/env bash
# Points the Python worker at the native Execution API and runs the canary against it.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

BASE="${1:-http://localhost:8080}"
TOKEN="${2:-$(cat rust/.dev-token)}"
COMPOSE="docker compose -p airflow-original -f docker-compose.yaml -f compose.harness.yaml"

sh scripts/db-reset.sh >/dev/null
pkill -f "airflow-execution" 2>/dev/null || true
(sh scripts/run-rust-execution.sh > /tmp/execution.log 2>&1 &)
for _ in $(seq 1 30); do
  code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18093/execution/health || true)
  [ "$code" = "200" ] && break
  sleep 1
done

$COMPOSE -f compose.execution.yaml up -d airflow-worker >/dev/null
cleanup() {
  pkill -f "airflow-execution" 2>/dev/null || true
  $COMPOSE up -d airflow-worker >/dev/null 2>&1 || true
}
trap cleanup EXIT

CANARY_SKIP_RESET=1 sh harness/canary/run.sh "$BASE" "$TOKEN"
