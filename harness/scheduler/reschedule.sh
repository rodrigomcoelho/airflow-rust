#!/usr/bin/env bash
# U9: a rescheduled attempt (`/state up_for_reschedule` + `ReadyToRescheduleDep`) resumes without
# spending a retry, under the reference stack and under the all-native runtime.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh

MODE="${1:-original}"
REST="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
HOME_DIR="$(mktemp -d)"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }

cp harness/scheduler/fixtures/reschedule.py dags/
cleanup() {
  pkill -f "airflow-scheduler" 2>/dev/null || true
  pkill -f "target/debug/airflow-worker" 2>/dev/null || true
  pkill -f airflow-execution 2>/dev/null || true
  rm -f dags/reschedule.py
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
  rm -rf "$HOME_DIR"
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from dag where dag_id = 'reschedule'")" = "1" ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from dag where dag_id = 'reschedule'")" = "1" ] || {
  echo "the dag-processor did not pick up the fixture" >&2; exit 1; }
psql_q "update dag set is_paused = false where dag_id = 'reschedule'" >/dev/null

if [ "$MODE" = "--rust" ]; then
  $COMPOSE stop airflow-scheduler airflow-worker >/dev/null
  pkill -f airflow-execution 2>/dev/null || true
  (sh scripts/run-rust-execution.sh > /tmp/reschedule-execution.log 2>&1 &)
  for _ in $(seq 1 30); do
    curl -s -o /dev/null -m 1 http://localhost:18093/execution/health && break
    sleep 1
  done
  (sh scripts/run-rust-scheduler.sh > /tmp/reschedule-scheduler.log 2>&1 &)
  (AIRFLOW_HOME="$HOME_DIR" \
    AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" \
    AIRFLOW__LOGGING__BASE_LOG_FOLDER="$HOME_DIR/logs" \
    RUST_WORKER_PYTHON="$PWD/.venv/bin/python" \
    RUST_WORKER_EXECUTION_URL="http://localhost:18093/execution/" \
    target/debug/airflow-worker > /tmp/reschedule-worker.log 2>&1 &)
  sleep 3
fi

curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"reschedule_1","logical_date":"2026-11-19T00:00:00Z"}' \
  http://localhost:8080/api/v2/dags/reschedule/dagRuns

state=""
for _ in $(seq 1 180); do
  state=$(psql_q "select coalesce(state, '') from dag_run where dag_id = 'reschedule' and run_id = 'reschedule_1'")
  case "$state" in success|failed) break ;; esac
  sleep 1
done
printf 'run=%s\n' "$state"
psql_q "select 'ti=' || coalesce(state, 'null') || '|try=' || try_number || '|reschedules=' || (select count(*) from task_reschedule tr where tr.ti_id = ti.id) || '|duration=' || (duration is not null)::text
          from task_instance ti where dag_id = 'reschedule' and run_id = 'reschedule_1' and task_id = 'wait'"
[ "$state" = "success" ] || { echo "the rescheduled run did not succeed ($state)" >&2; exit 1; }
