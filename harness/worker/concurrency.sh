#!/usr/bin/env bash
# W3: the worker runs tasks in parallel slots (`worker_prefetch_multiplier=1` per slot). Four
# two-second tasks must finish in well under the serial time when the worker has four slots.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh

BASE="http://localhost:8080"
TOKEN="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
HOME_DIR="$(mktemp -d)"
psql_q() {
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null
}

cp harness/worker/fixtures/concurrency.py dags/
cleanup() {
  pkill -f "target/debug/airflow-worker" 2>/dev/null || true
  pkill -f airflow-execution 2>/dev/null || true
  rm -f dags/concurrency.py
  $COMPOSE start airflow-worker >/dev/null 2>&1 || true
  rm -rf "$HOME_DIR"
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
for _ in $(seq 1 60); do
  [ "$(psql_q "select count(*) from dag where dag_id = 'concurrency'")" = "1" ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from dag where dag_id = 'concurrency'")" = "1" ] || {
  echo "the dag-processor did not pick up the fixture" >&2; exit 1; }

pkill -f airflow-execution 2>/dev/null || true
$COMPOSE stop airflow-worker >/dev/null
(sh scripts/run-rust-execution.sh > /tmp/concurrency-execution.log 2>&1 &)
for _ in $(seq 1 30); do
  curl -s -o /dev/null -m 1 http://localhost:18093/execution/health && break
  sleep 1
done

run_once() {
  local slots="$1"
  pkill -f "target/debug/airflow-worker" 2>/dev/null || true
  (AIRFLOW_HOME="$HOME_DIR" \
    AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" \
    AIRFLOW__LOGGING__BASE_LOG_FOLDER="$HOME_DIR/logs" \
    AIRFLOW__CORE__EXECUTION_API_SERVER_URL="http://localhost:18093/execution/" \
    RUST_WORKER_PYTHON="$PWD/.venv/bin/python" \
    RUST_WORKER_EXECUTION_URL="http://localhost:18093/execution/" \
    RUST_WORKER_CONCURRENCY="$slots" \
    target/debug/airflow-worker > "/tmp/concurrency-worker-$slots.log" 2>&1 &)
  sleep 2
  local run_id="slots_$slots"
  psql_q "update dag set is_paused = false where dag_id = 'concurrency'" >/dev/null
  psql_q "delete from dag_run where dag_id = 'concurrency'" >/dev/null
  local started
  started=$(python3 -c 'import time; print(time.time())')
  curl -sS -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$run_id\",\"logical_date\":\"2026-11-19T00:00:00Z\"}" \
    "$BASE/api/v2/dags/concurrency/dagRuns"
  local state=""
  for _ in $(seq 1 240); do
    state=$(psql_q "select coalesce(state, '') from dag_run where dag_id = 'concurrency' and run_id = '$run_id'")
    case "$state" in success|failed) break ;; esac
    sleep 0.5
  done
  local elapsed
  elapsed=$(python3 -c "print(f'{$(python3 -c 'import time; print(time.time())') - $started:.1f}')")
  echo "slots=$slots state=$state elapsed=${elapsed}s"
  [ "$state" = "success" ] || { echo "run did not succeed with $slots slot(s)" >&2; exit 1; }
  echo "$elapsed"
}

parallel_time=$(run_once 4 | tail -1)
serial_time=$(run_once 1 | tail -1)
pkill -f "target/debug/airflow-worker" 2>/dev/null || true

python3 - "$parallel_time" "$serial_time" <<'PY'
import sys

parallel, serial = float(sys.argv[1]), float(sys.argv[2])
# Each task pays a fresh Python import on this host, so the assertion is relative: four slots must
# fit the four tasks in one batch, one slot must take roughly four.
assert parallel < serial * 0.6, f"4 slots {parallel}s is not clearly faster than 1 slot {serial}s"
# Four tasks sleep 2 s each, so one slot takes at least 8 s; the old 20 s bound came from the
# per-task Python import and fails on a fast host.
assert serial >= 8.0, f"1 slot took {serial}s; the fixture did not run four tasks"
print(f"concurrency: 4 slots {parallel}s, 1 slot {serial}s")
PY
echo "CONCURRENCY MATCHES"
