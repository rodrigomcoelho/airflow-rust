#!/usr/bin/env bash
# WK-03 (scheduler half): a terminal Celery result row repairs the task instance that still
# references it, exactly like 3.4.1's process_executor_events, and a Python worker keeps
# working with the Rust scheduler.
#
# Phase A: Rust scheduler + reference Python worker. A task nobody consumes stays queued; a
# terminal row is injected for it (what a worker that died before /state leaves behind); the
# Rust scheduler must fail it through handle_failure and log 'state mismatch'.
# Phase B: the same scenario on the reference scheduler, compared line by line.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

BASE="http://localhost:8080"
TOKEN="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
DAG="worker_executor_events"
RUN="events_run_1"
QUEUE="events_unconsumed"

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
redis_cli() { $COMPOSE exec -T redis redis-cli -n 0 --raw "$@" < /dev/null | tr -d '\r'; }

cleanup() {
  kill_own "target/debug/airflow-scheduler"
  kill_own "target/debug/airflow-execution"
  rm -f dags/worker_executor_events.py
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
}
trap cleanup EXIT

submit() {
  local code
  code=$(curl -sS -o /tmp/events-submit.json -w '%{http_code}' -X POST \
    -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$RUN\",\"logical_date\":\"2026-11-19T00:00:00Z\"}" \
    "$BASE/api/v2/dags/$DAG/dagRuns")
  case "$code" in
    200|201) ;;
    *) echo "cannot create $DAG/$RUN ($code): $(cat /tmp/events-submit.json)" >&2; exit 1 ;;
  esac
}

wait_dag() {
  for _ in $(seq 1 120); do
    [ "$(psql_q "select count(*) from dag where dag_id = '$DAG'")" = "1" ] && return 0
    sleep 2
  done
  echo "the dag-processor did not pick up the executor-events fixture" >&2
  exit 1
}

wait_for() {
  local query="$1" expected="$2" what="$3"
  for _ in $(seq 1 180); do
    [ "$(psql_q "$query")" = "$expected" ] && return 0
    sleep 1
  done
  echo "$what did not reach $expected (got '$(psql_q "$query")')" >&2
  return 1
}

# The worker's message is never consumed: the attempt stays queued with a Celery task id.
inject_terminal_row() {
  local external
  external=$(psql_q "select external_executor_id from task_instance
                      where dag_id='$DAG' and run_id='$RUN' and task_id='queued_only'")
  [ -n "$external" ] || { echo "the queued task has no external executor id" >&2; exit 1; }
  psql_q "insert into celery_taskmeta (id, task_id, status, result, date_done, traceback)
          values (nextval('task_id_sequence'), '$external', 'FAILURE', null,
                  (now() at time zone 'utc'), 'injected executor failure')
          on conflict (task_id) do update
             set status = 'FAILURE', date_done = excluded.date_done,
                 traceback = excluded.traceback" >/dev/null
}

dump() {
  psql_q "select 'work ' || coalesce(t.state, 'null')
            from task_instance t where t.dag_id='$DAG' and t.run_id='$RUN' and t.task_id='work'
           union all
           select 'queued_only ' || coalesce(t.state, 'null') || ' try=' || t.try_number
                  || ' live=' || coalesce(t.working_set::text, 'null')
                  || ' archived=' || coalesce(t.archived_reason, 'null')
            from task_instance t where t.dag_id='$DAG' and t.run_id='$RUN' and t.task_id='queued_only'
           union all
           select 'state_mismatch_logs ' || count(*)
            from log where event='state mismatch' and dag_id='$DAG' and run_id='$RUN'"
}

cp harness/worker/fixtures/executor_events.py dags/worker_executor_events.py
sh scripts/db-reset.sh >/dev/null
wait_dag
psql_q "update dag set is_paused = false where dag_id = '$DAG'" >/dev/null

# Phase A: the Rust scheduler with the reference Python worker.
$COMPOSE stop airflow-scheduler >/dev/null
$COMPOSE start airflow-worker >/dev/null
kill_own "target/debug/airflow-scheduler"
kill_own "target/debug/airflow-execution"
redis_cli DEL default "$QUEUE" unacked unacked_index unacked_mutex >/dev/null
(sh scripts/run-rust-scheduler.sh > /tmp/worker-executor-events-scheduler.log 2>&1 &)
sleep 2
submit
wait_for "select coalesce(state, '') from task_instance where dag_id='$DAG' and run_id='$RUN' and task_id='work'" success "work"
wait_for "select count(*) from task_instance where dag_id='$DAG' and run_id='$RUN' and task_id='queued_only' and state='queued' and external_executor_id is not null" 1 "queued_only queued"
inject_terminal_row
wait_for "select coalesce(state, '') from task_instance where dag_id='$DAG' and run_id='$RUN' and task_id='queued_only'" failed "queued_only repaired"
RUST_DUMP="$(dump)"
redis_cli DEL "$QUEUE" >/dev/null

# Phase B: the reference scheduler, same scenario.
kill_own "target/debug/airflow-scheduler"
sh scripts/db-reset.sh >/dev/null
$COMPOSE start airflow-scheduler airflow-worker >/dev/null
wait_dag
psql_q "update dag set is_paused = false where dag_id = '$DAG'" >/dev/null
sleep 3
redis_cli DEL default "$QUEUE" unacked unacked_index unacked_mutex >/dev/null
submit
wait_for "select coalesce(state, '') from task_instance where dag_id='$DAG' and run_id='$RUN' and task_id='work'" success "work (reference)"
wait_for "select count(*) from task_instance where dag_id='$DAG' and run_id='$RUN' and task_id='queued_only' and state='queued' and external_executor_id is not null" 1 "queued_only queued (reference)"
inject_terminal_row
wait_for "select coalesce(state, '') from task_instance where dag_id='$DAG' and run_id='$RUN' and task_id='queued_only'" failed "queued_only repaired (reference)"
REF_DUMP="$(dump)"
redis_cli DEL "$QUEUE" >/dev/null

[ "$RUST_DUMP" = "$REF_DUMP" ] || {
  echo "the Rust scheduler outcome differs from 3.4.1:" >&2
  echo "rust:" >&2; echo "$RUST_DUMP" >&2
  echo "reference:" >&2; echo "$REF_DUMP" >&2
  exit 1
}
echo "$RUST_DUMP"
echo "executor events: ok"
