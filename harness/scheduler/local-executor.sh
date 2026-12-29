#!/usr/bin/env bash
# WK-12: LocalExecutor runs tasks through the local supervisor (no Redis). Compares normal
# success, a task process killed by SIGKILL, a task command that fails on import, and orphan
# handling after scheduler restart, and SIGTERM with a task running (the scheduler waits for it).
# Both sides use LocalExecutor.
# Usage: harness/scheduler/local-executor.sh [original|--rust]
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
TOKEN="$(cat .dev-token)"

psql_q() {
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null
}

dump_scheduler_log() {
  echo "===scheduler log (${MODE})===" >&2
  if [ "$MODE" = "--rust" ]; then
    tail -200 /tmp/scheduler-local-executor.log >&2 2>&1 || true
  else
    $COMPOSE logs --no-color --tail=200 airflow-scheduler >&2 2>&1 || true
  fi
}

cleanup() {
  if [ "$MODE" = "--rust" ]; then
    kill_own "airflow-scheduler"
  else
    $COMPOSE stop airflow-scheduler >/dev/null 2>&1 || true
  fi
  # Both modes stop the reference scheduler and worker: the next step needs them back.
  $COMPOSE up -d --no-deps airflow-scheduler airflow-worker >/dev/null 2>&1 || true
}
trap cleanup EXIT

wait_state() {
  local dag_id="$1" run_id="$2" want="$3" tries="${4:-90}"
  local got=""
  for _ in $(seq 1 "$tries"); do
    got="$(psql_q "select coalesce(state,'null') from dag_run where dag_id='${dag_id}' and run_id='${run_id}'")"
    [ "$got" = "$want" ] && return 0
    sleep 1
  done
  echo "timeout waiting for ${dag_id}.${run_id} state=${want} got=${got}" >&2
  psql_q "select dag_id,run_id,state from dag_run where dag_id like 'local_executor_%' order by dag_id,run_id" >&2 || true
  psql_q "select dag_id,run_id,task_id,state,try_number,max_tries from task_instance where dag_id like 'local_executor_%' order by dag_id,run_id,task_id" >&2 || true
  dump_scheduler_log
  return 1
}

dump() {
  psql_q "select dag_id || '|' || run_id || '|' || coalesce(state,'null') from dag_run where dag_id like 'local_executor_%' order by dag_id,run_id"
  psql_q "select dag_id || '|' || run_id || '|' || task_id || '|' || coalesce(state,'null') || '|' || try_number::text || '|' || max_tries::text from task_instance where dag_id like 'local_executor_%' order by dag_id,run_id,task_id"
}

sh scripts/db-reset.sh >/dev/null
cp harness/scheduler/fixtures/local_executor_probe.py dags/
$COMPOSE stop airflow-scheduler airflow-worker >/dev/null 2>&1 || true
kill_own "airflow-scheduler"
$COMPOSE up -d --force-recreate airflow-dag-processor >/dev/null 2>&1 || true

# Wait for the probe dags to be parsed.
for dag in local_executor_ok local_executor_sigkill local_executor_import_error local_executor_long; do
  for _ in $(seq 1 60); do
    found="$(psql_q "select count(*) from dag where dag_id='${dag}'")"
    [ "$found" = "1" ] && break
    sleep 1
  done
  [ "${found:-0}" = "1" ] || { echo "dag ${dag} not parsed" >&2; exit 1; }
  psql_q "update dag set is_paused = false where dag_id='${dag}'" >/dev/null
done

start_scheduler() {
  if [ "$MODE" = "--rust" ]; then
    (AIRFLOW__CORE__EXECUTOR=LocalExecutor sh scripts/run-rust-scheduler.sh > /tmp/scheduler-local-executor.log 2>&1 &)
  else
    local override
    override="$(mktemp /tmp/local-exec-override.XXXXXX.yaml)"
    cat > "$override" <<'YAML'
services:
  airflow-scheduler:
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__SCHEDULER__ORPHANED_TASKS_CHECK_INTERVAL: "5"
      AIRFLOW__SCHEDULER__SCHEDULER_HEALTH_CHECK_THRESHOLD: "20"
YAML
    $COMPOSE -f "$override" up -d --no-deps --force-recreate airflow-scheduler >/dev/null
    rm -f "$override"
  fi
}

stop_scheduler() {
  if [ "$MODE" = "--rust" ]; then
    # Mirror docker stop: SIGTERM, grace period, then force-kill the scheduler and the
    # supervisor process group (the container would lose every process).
    kill_own "airflow-scheduler"
    sleep 10
    for pat in "airflow-scheduler" "airflow-worker --local-executor"; do
      for pid in $(pgrep -f "$pat" 2>/dev/null); do
        if [ -L "/proc/$pid/cwd" ]; then
          _cwd="$(readlink "/proc/$pid/cwd" 2>/dev/null || sudo -n readlink "/proc/$pid/cwd" 2>/dev/null || true)"
        else
          _cwd="$(lsof -a -p "$pid" -d cwd -Fn 2>/dev/null | sed -n 's/^n//p' || true)"
        fi
        if [ "$_cwd" = "$(pwd -P)" ]; then
          _pgid="$(ps -o pgid= -p "$pid" 2>/dev/null | tr -d ' ' || true)"
          # Only a group leader (the supervisor): the scheduler shares the group of this script.
          [ "$_pgid" = "$pid" ] && kill -9 -- "-$_pgid" 2>/dev/null || true
          kill -9 "$pid" 2>/dev/null || true
        fi
      done
    done
  else
    $COMPOSE stop airflow-scheduler >/dev/null 2>&1 || true
  fi
}

start_scheduler

create_run() {
  local dag_id="$1" run_id="$2" logical="$3"
  curl -sS -f -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"${run_id}\",\"logical_date\":\"${logical}\"}" \
    "http://localhost:8080/api/v2/dags/${dag_id}/dagRuns"
}

create_run local_executor_ok ok1 2026-12-01T00:00:00Z
create_run local_executor_sigkill sigkill1 2026-12-01T00:00:00Z
create_run local_executor_import_error import1 2026-12-01T00:00:00Z

wait_state local_executor_ok ok1 success 90
wait_state local_executor_sigkill sigkill1 failed 120
wait_state local_executor_import_error import1 failed 120

# Scheduler restart while a task is running (orphan handling).
create_run local_executor_long long1 2026-12-01T00:00:00Z
for _ in $(seq 1 60); do
  st="$(psql_q "select coalesce(state,'null') from task_instance where dag_id='local_executor_long' and run_id='long1' and task_id='long_running'")"
  [ "$st" = "running" ] && break
  sleep 1
done
[ "${st:-}" = "running" ] || { echo "long task never reached running (state=${st:-null})" >&2; dump_scheduler_log; exit 1; }

stop_scheduler
sleep 25
start_scheduler

# After restart the orphaned running attempt must be handled (reset/fail path) and run reaches a terminal state.
wait_state local_executor_long long1 success 180

# SIGTERM with a task running: `executor.end()` waits for it, then the job ends as success.
create_run local_executor_long term1 2026-12-02T00:00:00Z
for _ in $(seq 1 60); do
  st="$(psql_q "select coalesce(state,'null') from task_instance where dag_id='local_executor_long' and run_id='term1' and task_id='long_running'")"
  [ "$st" = "running" ] && break
  sleep 1
done
[ "${st:-}" = "running" ] || { echo "long task never reached running (state=${st:-null})" >&2; dump_scheduler_log; exit 1; }
job="$(psql_q "select queued_by_job_id from task_instance where dag_id='local_executor_long' and run_id='term1' and working_set")"
if [ "$MODE" = "--rust" ]; then
  kill_own "airflow-scheduler"
else
  $COMPOSE kill -s TERM airflow-scheduler >/dev/null 2>&1
fi
job_state=""
for _ in $(seq 1 90); do
  job_state="$(psql_q "select state from job where id=${job}")"
  [ "$job_state" = "success" ] && break
  sleep 1
done
# Task state, job state, and whether the job ended after the task did.
sigterm="$(psql_q "select 'sigterm|' || ti.state || '|' || j.state || '|' || coalesce((j.end_date >= ti.end_date)::text, 'null') from task_instance ti join job j on j.id = ti.queued_by_job_id where ti.dag_id='local_executor_long' and ti.run_id='term1' and j.id=${job}")"
echo "$sigterm"
[ "$sigterm" = "sigterm|success|success|true" ] || { dump_scheduler_log; exit 1; }
start_scheduler
wait_state local_executor_long term1 success 90

# Idle memory measurement (not compared): write scheduler+supervisor RSS on both sides.
{
  echo "===MEMORY ${MODE}==="
  if [ "$MODE" = "--rust" ]; then
    ps -o pid,rss,command -p $(pgrep -f "airflow-scheduler|airflow-worker --local-executor" | tr '\n' ',' | sed 's/,$//') 2>/dev/null || true
  else
    $COMPOSE exec -T airflow-scheduler sh -c 'ps -eo pid,rss,args 2>/dev/null | grep -E "PID|[a]irflow scheduler|[L]ocalExecutor" | grep -v "ps -eo" || true' 2>/dev/null || true
  fi
} > "/tmp/local-executor-memory-${MODE#--}.txt" 2>&1 || true
cat "/tmp/local-executor-memory-${MODE#--}.txt" >&2 || true
dump
