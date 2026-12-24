#!/usr/bin/env bash
# W3: the worker runs tasks in parallel slots (`worker_prefetch_multiplier=1` per slot). Four
# five-second tasks must overlap when the worker has four slots, and must not overlap with one.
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

# The peak number of task instances running at the same time, from their own start and end
# timestamps: one event +1 at a start and -1 at an end, ends first at an equal instant.
overlap() {
  psql_q "select task_id, coalesce(extract(epoch from start_date)::text, ''), \
                 coalesce(extract(epoch from end_date)::text, '') \
          from task_instance where dag_id = 'concurrency' and run_id = '$1' order by task_id" |
    python3 -c '
import sys

events, tasks = [], 0
for line in sys.stdin:
    _, start, end = line.rstrip("\n").split("|")
    if not start or not end:
        continue
    tasks += 1
    events += [(float(start), 1), (float(end), -1)]
peak = running = 0
for _, delta in sorted(events, key=lambda event: (event[0], event[1])):
    running += delta
    peak = max(peak, running)
print(tasks, peak)
'
}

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
  curl -sS -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$run_id\",\"logical_date\":\"2026-11-19T00:00:00Z\"}" \
    "$BASE/api/v2/dags/concurrency/dagRuns"
  local state=""
  for _ in $(seq 1 240); do
    state=$(psql_q "select coalesce(state, '') from dag_run where dag_id = 'concurrency' and run_id = '$run_id'")
    case "$state" in success|failed) break ;; esac
    sleep 0.5
  done
  [ "$state" = "success" ] || { echo "run did not succeed with $slots slot(s)" >&2; exit 1; }
  local tasks peak
  read -r tasks peak <<<"$(overlap "$run_id")"
  echo "slots=$slots tasks=$tasks peak=$peak"
  echo "$peak"
}

parallel_peak=$(run_once 4 | tail -1)
serial_peak=$(run_once 1 | tail -1)
pkill -f "target/debug/airflow-worker" 2>/dev/null || true

python3 - "$parallel_peak" "$serial_peak" <<'PY'
import sys

parallel, serial = int(sys.argv[1]), int(sys.argv[2])
# Four 5 s tasks: four slots run at least three at once (four if the host is fast enough to
# start them together), one slot can only ever run one.
assert parallel >= 3, f"4 slots peaked at {parallel} tasks at once"
assert serial == 1, f"1 slot peaked at {serial} tasks at once"
print(f"concurrency: 4 slots peak {parallel}, 1 slot peak {serial}")
PY
echo "CONCURRENCY MATCHES"
