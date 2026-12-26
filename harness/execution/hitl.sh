#!/usr/bin/env bash
# E16: Human-in-the-loop. The task parks in `awaiting_input` through the native Execution API, the
# (original) Core API records the response and resumes it, and the task completes.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh

MODE="${1:-original}"
REST="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
HOME_DIR="$(mktemp -d)"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }

cp harness/execution/fixtures/hitl.py dags/
cleanup() {
  pkill -f "airflow-scheduler" 2>/dev/null || true
  pkill -f "target/debug/airflow-worker" 2>/dev/null || true
  pkill -f airflow-execution 2>/dev/null || true
  rm -f dags/hitl.py
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
  rm -rf "$HOME_DIR"
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from dag where dag_id = 'hitl'")" = "1" ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from dag where dag_id = 'hitl'")" = "1" ] || {
  echo "the dag-processor did not pick up the fixture" >&2; exit 1; }
psql_q "update dag set is_paused = false where dag_id = 'hitl'" >/dev/null

if [ "$MODE" = "--rust" ]; then
  $COMPOSE stop airflow-scheduler airflow-worker >/dev/null
  pkill -f airflow-execution 2>/dev/null || true
  (sh scripts/run-rust-execution.sh > /tmp/hitl-execution.log 2>&1 &)
  for _ in $(seq 1 30); do
    curl -s -o /dev/null -m 1 http://localhost:18093/execution/health && break
    sleep 1
  done
  (sh scripts/run-rust-scheduler.sh > /tmp/hitl-scheduler.log 2>&1 &)
  (AIRFLOW_HOME="$HOME_DIR" \
    AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" \
    AIRFLOW__LOGGING__BASE_LOG_FOLDER="$HOME_DIR/logs" \
    RUST_WORKER_PYTHON="$PWD/.venv/bin/python" \
    RUST_WORKER_EXECUTION_URL="http://localhost:18093/execution/" \
    target/debug/airflow-worker > /tmp/hitl-worker.log 2>&1 &)
  sleep 3
fi

curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"hitl_1","logical_date":"2026-11-19T00:00:00Z"}' \
  http://localhost:8080/api/v2/dags/hitl/dagRuns

state=""
for _ in $(seq 1 90); do
  state=$(psql_q "select coalesce(state, '') from task_instance where dag_id = 'hitl' and run_id = 'hitl_1' and task_id = 'approve'")
  [ "$state" = "awaiting_input" ] && break
  sleep 1
done
[ "$state" = "awaiting_input" ] || { echo "the task did not park ($state)" >&2; exit 1; }
# The other two tasks write their hitl_detail when they park too, but not necessarily before
# "approve" does: wait for all three rows (their response timeout is one second) and print them in
# task order, so the A/B output does not depend on who got there first.
parked_rows=""
for _ in $(seq 1 40); do
  parked_rows=$(psql_q "select options::text || '|' || subject from hitl_detail h join task_instance ti on ti.id = h.ti_id where ti.dag_id='hitl' and ti.run_id='hitl_1' order by ti.task_id")
  [ "$(printf '%s\n' "$parked_rows" | sed '/^$/d' | wc -l | tr -d ' ')" = "3" ] && break
  sleep 0.2
done
row_count=$(printf '%s\n' "$parked_rows" | sed '/^$/d' | wc -l | tr -d ' ')
[ "$row_count" = "3" ] || {
  echo "the three HITL detail rows did not appear ($row_count)" >&2
  exit 1
}
printf 'parked=%s|%s\n' "$state" "$parked_rows"

TI=$(psql_q "select id from task_instance where dag_id='hitl' and run_id='hitl_1' and task_id='approve'")
code=$(curl -sS -o /tmp/hitl-response.json -w '%{http_code}' -X PATCH \
  -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"chosen_options":["Approve"],"params_input":{}}' \
  "http://localhost:8080/api/v2/dags/hitl/dagRuns/hitl_1/taskInstances/approve/-1/hitlDetails")
echo "response=$code $(.venv/bin/python -c "import json;d=json.load(open('/tmp/hitl-response.json'));print(str(d.get('response_received'))+'|'+str(d.get('chosen_options')))" 2>/dev/null)"

result=""
for _ in $(seq 1 120); do
  result=$(psql_q "select coalesce(state, '') || '|' || how from (select ti.state, 'try=' || ti.try_number as how from task_instance ti where ti.dag_id='hitl' and ti.run_id='hitl_1' and ti.task_id='approve') s")
  case "$result" in success*|failed*) break ;; esac
  sleep 1
done
printf 'done=%s\n' "$result"
[ "${result%%|*}" = "success" ] || { echo "the approved task did not succeed ($result)" >&2; exit 1; }
psql_q "select 'detail=' || (responded_at is not null)::text || '|' || coalesce(chosen_options::text, '-') || '|' || (responded_by is not null)::text from hitl_detail where ti_id = '$TI'"

# The same run also has two tasks that nobody answers: the scheduler sweep must resolve them
# without a human -- one with the configured defaults, one with the timeout failure event.
# 3.4.1 checks HITL timeouts on trigger_timeout_check_interval (default 15s); 120s gives slack.
swept=""
sweep_start=$SECONDS
for _ in $(seq 1 120); do
  swept=$(psql_q "select count(*) from task_instance
                   where dag_id = 'hitl' and run_id = 'hitl_1' and working_set
                     and task_id like 'timeout%' and state in ('success', 'failed')")
  [ "$swept" = "2" ] && break
  sleep 1
done
echo "hitl sweep wait (${MODE}): $((SECONDS - sweep_start))s" >&2
[ "$swept" = "2" ] || { echo "the timeout sweep did not resolve both tasks" >&2; exit 1; }
psql_q "select string_agg(task_id || '|' || coalesce(state, 'null') || '|try=' || try_number, ','
                       order by task_id)
          from task_instance
         where dag_id = 'hitl' and run_id = 'hitl_1' and working_set
           and task_id like 'timeout%'"
psql_q "select 'defaults=' || coalesce(chosen_options::text, '-') || '|responded='
                   || (h.responded_at is not null)::text || '|by='
                   || (h.responded_by is not null)::text
          from hitl_detail h join task_instance ti on ti.id = h.ti_id
         where ti.run_id = 'hitl_1' and ti.task_id = 'timeout_default'"
psql_q "select 'unanswered=' || (h.responded_at is not null)::text
          from hitl_detail h join task_instance ti on ti.id = h.ti_id
         where ti.run_id = 'hitl_1' and ti.task_id = 'timeout_fail'"
