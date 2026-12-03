#!/usr/bin/env bash
# Layer B for the native scheduler: reset, replace the reference scheduler with the Rust one,
# then run the canary against the same golden.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

BASE="${1:-http://localhost:8080}"
TOKEN="${2:-$(cat rust/.dev-token)}"
COMPOSE="docker compose -p airflow-original -f docker-compose.yaml -f compose.harness.yaml"

sh scripts/db-reset.sh >/dev/null
$COMPOSE stop airflow-scheduler >/dev/null

sh scripts/run-rust-scheduler.sh > /tmp/rust-scheduler.log 2>&1 &
SCHED=$!
cleanup() {
  kill "$SCHED" 2>/dev/null || true
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
}
trap cleanup EXIT

CANARY_SKIP_RESET=1 sh harness/canary/run.sh "$BASE" "$TOKEN"
