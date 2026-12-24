#!/usr/bin/env bash
# W2: consume and execute the canary's workloads with the Rust worker (bridge runs in the container).
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh

BASE="${1:-http://localhost:8080}"
TOKEN="${2:-$(cat .dev-token)}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"

sh scripts/db-reset.sh >/dev/null
$COMPOSE stop airflow-worker >/dev/null
pkill -f "airflow-worker" 2>/dev/null || true
(target/debug/airflow-worker > /tmp/rust-worker.log 2>&1 &)
cleanup() {
  pkill -f "airflow-worker" 2>/dev/null || true
  $COMPOSE start airflow-worker >/dev/null 2>&1 || true
}
trap cleanup EXIT
sleep 1

CANARY_SKIP_RESET=1 sh harness/canary/run.sh "$BASE" "$TOKEN"
