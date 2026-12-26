#!/usr/bin/env bash
# WK-03 (scheduler half): terminal Celery result rows repair the task instance that still
# references them, exactly like 3.4.1's process_executor_events, and a Python worker keeps
# working with the Rust scheduler.
#
# One scenario runs twice, on the Rust scheduler and on the reference one, and the dumps are
# compared:
# - a task nobody consumes stays queued; a FAILURE row is injected for it (what a worker that
#   died before /state leaves behind) -> the scheduler fails it through handle_failure;
# - a retryable task gets a FAILURE row -> up_for_retry, then a new try is queued;
# - a task resumed after a deferral (next_method set) has its old SUCCESS row -> untouched;
# - the normal task runs on the reference Python worker (mixed fleet).
# Then, with the result table renamed away, the Rust scheduler must still queue a task.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

BASE="http://localhost:8080"
TOKEN="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
DAG="worker_executor_events"
DOWN_DAG="worker_executor_events_down"
RUN="events_run_1"
QUEUE="events_unconsumed"
SCHED_LOG=/tmp/worker-executor-events-scheduler.log

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
redis_cli() { $COMPOSE exec -T redis redis-cli -n 0 --raw "$@" < /dev/null | tr -d '\r'; }

restore_celery_table() {
  psql_q "alter table if exists celery_taskmeta_hidden rename to celery_taskmeta" >/dev/null 2>&1 || true
}

cleanup() {
  restore_celery_table
  kill_own "target/debug/airflow-scheduler"
  kill_own "target/debug/airflow-execution"
  rm -f dags/worker_executor_events.py
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
}
trap cleanup EXIT

submit() {
  local dag="$1" code
  code=$(curl -sS -o /tmp/events-submit.json -w '%{http_code}' -X POST \
    -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$RUN\",\"logical_date\":\"2026-11-19T00:00:00Z\"}" \
    "$BASE/api/v2/dags/$dag/dagRuns")
  case "$code" in
    200|201) ;;
    *) echo "cannot create $dag/$RUN ($code): $(cat /tmp/events-submit.json)" >&2; exit 1 ;;
  esac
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

wait_dag() {
  local dag="$1"
  for _ in $(seq 1 120); do
    [ "$(psql_q "select count(*) from dag where dag_id = '$dag'")" = "1" ] && break
    sleep 2
  done
  [ "$(psql_q "select count(*) from dag where dag_id = '$dag'")" = "1" ] || {
    echo "the dag-processor did not pick up $dag" >&2
    exit 1
  }
  psql_q "update dag set is_paused = false where dag_id = '$dag'" >/dev/null
}

inject() {
  local task="$1" status="$2"
  local external
  external=$(psql_q "select external_executor_id from task_instance
                      where dag_id='$DAG' and run_id='$RUN' and task_id='$task'")
  [ -n "$external" ] || { echo "$task has no external executor id" >&2; exit 1; }
  psql_q "insert into celery_taskmeta (id, task_id, status, result, date_done, traceback)
          values (nextval('task_id_sequence'), '$external', '$status', null,
                  case when '$status' in ('SUCCESS', 'FAILURE', 'REVOKED')
                       then (now() at time zone 'utc') end,
                  'injected executor failure')
          on conflict (task_id) do update
             set status = excluded.status, date_done = excluded.date_done,
                 traceback = excluded.traceback" >/dev/null
}

dump() {
  psql_q "select t.task_id || ' try=' || t.try_number || ' ' || coalesce(t.state, 'null')
                 || ' live=' || coalesce(t.working_set::text, 'null')
                 || ' celery=' || coalesce(c.status, 'none')
            from task_instance t
            left join celery_taskmeta c on c.task_id = t.external_executor_id
           where t.dag_id = '$DAG' and t.run_id = '$RUN'
           order by t.task_id, t.try_number"
}

# One scenario on the given scheduler; prints the dump.
run_scenario() {
  local mode="$1"
  sh scripts/db-reset.sh >/dev/null
  if [ "$mode" = "rust" ]; then
    $COMPOSE stop airflow-scheduler >/dev/null
    kill_own "target/debug/airflow-scheduler"
    (sh scripts/run-rust-scheduler.sh > "$SCHED_LOG" 2>&1 &)
  else
    kill_own "target/debug/airflow-scheduler"
    $COMPOSE start airflow-scheduler >/dev/null
  fi
  $COMPOSE start airflow-worker >/dev/null
  wait_dag "$DAG"
  redis_cli DEL default "$QUEUE" unacked unacked_index unacked_mutex >/dev/null
  submit "$DAG"
  wait_for "select coalesce(state, '') from task_instance where dag_id='$DAG' and run_id='$RUN' and task_id='work'" success "work"
  wait_for "select count(*) from task_instance where dag_id='$DAG' and run_id='$RUN' and task_id in ('queued_only','retryable','resumed') and state='queued' and external_executor_id is not null" 3 "the queued tasks"

  # The trigger resumed a deferred task: next_method is set and its old row says SUCCESS.
  psql_q "update task_instance set next_method='execute'
           where dag_id='$DAG' and run_id='$RUN' and task_id='resumed'" >/dev/null
  inject queued_only FAILURE
  inject retryable FAILURE
  inject resumed SUCCESS
  wait_for "select coalesce(state, '') from task_instance where dag_id='$DAG' and run_id='$RUN' and task_id='queued_only'" failed "queued_only repaired"
  wait_for "select coalesce(state, '') from task_instance where dag_id='$DAG' and run_id='$RUN' and task_id='retryable' and try_number=2" queued "retryable retried"
  # The resumed task must stay queued with its SUCCESS row.
  sleep 5
  [ "$(psql_q "select coalesce(state, '') from task_instance where dag_id='$DAG' and run_id='$RUN' and task_id='resumed'")" = "queued" ] || {
    echo "the resumed task was failed by its old SUCCESS row" >&2
    exit 1
  }
  redis_cli DEL "$QUEUE" >/dev/null
  dump
}

cp harness/worker/fixtures/executor_events.py dags/worker_executor_events.py
RUST_DUMP="$(run_scenario rust)"

# The result table is gone (Celery creates it lazily): the pass must still queue a task,
# log once and cool down instead of ending.
redis_cli DEL "$QUEUE" >/dev/null
wait_dag "$DOWN_DAG"
psql_q "alter table celery_taskmeta rename to celery_taskmeta_hidden" >/dev/null
submit "$DOWN_DAG"
wait_for "select count(*) from task_instance where dag_id='$DOWN_DAG' and run_id='$RUN' and state='queued'" 1 "a task queued without the result table"
for _ in $(seq 1 30); do
  grep -q "cannot read Celery executor events" "$SCHED_LOG" && break
  sleep 1
done
grep -q "cannot read Celery executor events" "$SCHED_LOG" || {
  echo "the scheduler did not log the missing result table" >&2
  exit 1
}
restore_celery_table
redis_cli DEL "$QUEUE" >/dev/null

REF_DUMP="$(run_scenario reference)"

[ "$RUST_DUMP" = "$REF_DUMP" ] || {
  echo "the Rust scheduler outcome differs from 3.4.1:" >&2
  echo "rust:" >&2; echo "$RUST_DUMP" >&2
  echo "reference:" >&2; echo "$REF_DUMP" >&2
  exit 1
}
echo "$RUST_DUMP"
echo "executor events: ok"
