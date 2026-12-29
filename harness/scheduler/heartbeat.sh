#!/usr/bin/env bash
# U9: a task whose worker stopped heartbeating is failed by the scheduler — retried while tries
# remain, failed outright when they do not. Usage: harness/scheduler/heartbeat.sh [original|--rust]
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
TOKEN="$(cat .dev-token)"

psql_q() {
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null
}

dump() {
  psql_q "select task_id || '|' || coalesce(state, 'null') || '|' || try_number || '|' || coalesce(working_set::text, 'null') || '|' || coalesce(archived_reason, '-') || '|' || (next_method is null)::text
          from task_instance where dag_id = 'canary' and run_id = 'heartbeat_1' and task_id in ('bash', 'flaky')
          order by task_id, try_number;
          select task_id || '|' || event || '|' || try_number || '|' || coalesce(extra, '-')
          from log where dag_id = 'canary' and run_id = 'heartbeat_1' and event in ('failed', 'heartbeat timeout') order by task_id, event;
          select 'stale job|' || state || '|' || (end_date is null)::text from job where hostname = 'stale'"
}

sh scripts/db-reset.sh >/dev/null
# A scheduler that died without ending its job row: the next one to start marks it failed.
psql_q "insert into job (state, job_type, start_date, latest_heartbeat, hostname)
        values ('running', 'SchedulerJob', now() - interval '1 hour', now() - interval '10 minutes', 'stale')" >/dev/null

if [ "$MODE" = "--rust" ]; then
  $COMPOSE stop airflow-scheduler airflow-worker >/dev/null 2>&1 || true
  pkill -f "airflow-scheduler" 2>/dev/null || true
  (sh scripts/run-rust-scheduler.sh > /tmp/scheduler-heartbeat.log 2>&1 &)
else
  $COMPOSE restart airflow-scheduler >/dev/null 2>&1 || true
  $COMPOSE stop airflow-worker >/dev/null 2>&1 || true
fi
# Wait for the scheduler under test to register its job row (the Rust binary may still be starting).
JOB=""
for _ in $(seq 1 30); do
  JOB="$(psql_q "select id from job where job_type = 'SchedulerJob' and state = 'running' and coalesce(hostname, '') <> 'stale' order by id desc limit 1")"
  [ -n "$JOB" ] && break
  sleep 1
done
[ -n "$JOB" ] || { echo "no running scheduler job" >&2; exit 1; }

curl -sS -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"heartbeat_1","logical_date":"2026-11-19T00:00:00Z"}' \
  http://localhost:8080/api/v2/dags/canary/dagRuns
psql_q "update dag_run set state = 'running', start_date = now() where dag_id = 'canary' and run_id = 'heartbeat_1';
        update task_instance set state = 'running', start_date = now() - interval '2 minutes',
               last_heartbeat_at = now() - interval '10 minutes', queued_by_job_id = $JOB,
               max_tries = 0, try_number = 1
         where dag_id = 'canary' and run_id = 'heartbeat_1' and task_id = 'bash';
        update task_instance set state = 'running', start_date = now() - interval '2 minutes',
               last_heartbeat_at = now() - interval '10 minutes', queued_by_job_id = $JOB,
               max_tries = 2, try_number = 1
         where dag_id = 'canary' and run_id = 'heartbeat_1' and task_id = 'flaky'" >/dev/null

sleep 18
dump > "/tmp/heartbeat-$MODE.txt"
cat "/tmp/heartbeat-$MODE.txt"

$COMPOSE start airflow-worker >/dev/null 2>&1 || true
if [ "$MODE" = "--rust" ]; then
  pkill -f "airflow-scheduler" 2>/dev/null || true
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
fi
