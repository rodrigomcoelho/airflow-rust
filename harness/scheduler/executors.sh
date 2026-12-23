#!/usr/bin/env bash
# WK-12: a task naming an executor the scheduler does not run stays scheduled (starved) in
# 3.4.1, while a normal task still reaches the queue. The worker stays stopped so the control
# task is deterministic (queued, not running/success).
# Usage: harness/scheduler/executors.sh [original|--rust]
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
TOKEN="$(cat .dev-token)"

psql_q() {
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null
}

# A failed or cancelled step must not leave the worker down, the native scheduler running or
# the executor override in place: later steps of the same job reuse this stack.
cleanup() {
  psql_q "update task_instance set executor = null
          where dag_id = 'canary' and run_id = 'executors_starved' and executor = 'NoSuchExecutor'" \
    >/dev/null 2>&1 || true
  pkill -f "airflow-scheduler" 2>/dev/null || true
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
}
trap cleanup EXIT

dump() {
  psql_q "select run_id || '|' || task_id || '|' || coalesce(state, 'null') || '|' || try_number
          from task_instance
          where dag_id = 'canary' and run_id in ('executors_ok', 'executors_starved')
            and task_id = 'bash'
          order by run_id"
}

sh scripts/db-reset.sh >/dev/null
$COMPOSE stop airflow-worker >/dev/null 2>&1 || true

# With no scheduler running, both runs and the executor override are in place before it looks.
$COMPOSE stop airflow-scheduler >/dev/null 2>&1 || true
pkill -f "airflow-scheduler" 2>/dev/null || true

create_run() {
  curl -sS -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$1\",\"logical_date\":\"2026-11-19T00:00:00Z\"}" \
    http://localhost:8080/api/v2/dags/canary/dagRuns
}
create_run executors_ok
create_run executors_starved
psql_q "update task_instance set executor = 'NoSuchExecutor'
        where dag_id = 'canary' and run_id = 'executors_starved' and task_id = 'bash'" >/dev/null

if [ "$MODE" = "--rust" ]; then
  (sh scripts/run-rust-scheduler.sh > /tmp/scheduler-executors.log 2>&1 &)
else
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
fi

# Wait for the control task to queue and the starved run to be scheduled at least once; a
# wrongly queued starved task also ends the wait, so the dump below shows it.
OK=""
STARVED=""
for _ in $(seq 1 60); do
  OK="$(psql_q "select coalesce(state, 'null') from task_instance
                where dag_id = 'canary' and run_id = 'executors_ok' and task_id = 'bash'")"
  STARVED="$(psql_q "select coalesce(state, 'null') from task_instance
                    where dag_id = 'canary' and run_id = 'executors_starved' and task_id = 'bash'")"
  [ "$OK" = "queued" ] && [ "$STARVED" != "null" ] && break
  sleep 1
done
[ "$OK" = "queued" ] || { echo "the control task never queued" >&2; exit 1; }
# Give a late (wrong) queue of the starved task the same chance as the control one.
sleep 5

dump > "/tmp/executors-$MODE.txt"
cat "/tmp/executors-$MODE.txt"
