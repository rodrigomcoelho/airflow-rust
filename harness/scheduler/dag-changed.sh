#!/usr/bin/env bash
# RSU gate: a RUNNING run whose Dag is edited under it, under the 3.4.1 scheduler and the
# native one. The edits delete a waiting task, add a new one, then bring the deleted one back;
# each edit is reparsed explicitly through a priority parsing request (the bundle refresh is
# 300 s, so nothing waits for it). task_instance rows with their Dag version numbers are diffed.
#
#   harness/scheduler/dag-changed.sh
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

BASE="http://localhost:8080"
TOKEN="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(mktemp -d)"
RUST_PIDS=()

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }

cleanup() {
  local rc=$?
  if [ "$rc" -ne 0 ]; then
    rm -rf /tmp/rsu-dag-changed-diagnostics
    cp -R "$WORK" /tmp/rsu-dag-changed-diagnostics 2>/dev/null || true
    echo "diagnostics kept in /tmp/rsu-dag-changed-diagnostics" >&2
  fi
  for pid in ${RUST_PIDS[@]+"${RUST_PIDS[@]}"}; do kill "$pid" 2>/dev/null || true; done
  kill_own "target/debug/airflow-scheduler"
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
  rm -f dags/dag_changed.py
  rm -rf "$WORK"
}
trap cleanup EXIT

wait_parsed() {
  for _ in $(seq 1 150); do
    [ "$(psql_q "select count(*) from dag where dag_id = 'dag_changed'")" = "1" ] && return 0
    sleep 2
  done
  echo "the dag-processor did not parse dag_changed" >&2
  psql_q "select filename || ': ' || stacktrace from import_error" >&2 || true
  return 1
}

wait_worker() {
  local health=""
  for _ in $(seq 1 60); do
    health=$(docker inspect -f '{{.State.Health.Status}}' airflow-original-airflow-worker-1 2>/dev/null || echo starting)
    [ "$health" = "healthy" ] && return 0
    sleep 2
  done
  echo "the reference worker is $health" >&2
  return 1
}

# Only dag_changed may create runs.
pause_others() {
  psql_q "update dag set is_paused = true where dag_id <> 'dag_changed'" >/dev/null
  psql_q "update dag set is_paused = false, is_draining = false where dag_id = 'dag_changed'" >/dev/null
}

# The explicit reparse: the dag-processor claims the request and parses that one file.
request_parse() {
  psql_q "insert into dag_priority_parsing_request (id, bundle_name, relative_fileloc)
          values (md5(random()::text || clock_timestamp()::text), 'dags-folder', 'dag_changed.py')" >/dev/null
}

wait_sql() {
  local expected="$1" query="$2" value=""
  for _ in $(seq 1 180); do
    value=$(psql_q "$query")
    [ "$value" = "$expected" ] && return 0
    sleep 1
  done
  echo "waiting for '$expected' from $query, got '$value'" >&2
  return 1
}

wait_versions() {
  local count=""
  for _ in $(seq 1 180); do
    count=$(psql_q "select count(*) from serialized_dag where dag_id = 'dag_changed'")
    [ "${count:-0}" -ge "$1" ] && return 0
    sleep 1
  done
  echo "dag_changed has $count serialized versions, expected $1" >&2
  return 1
}

trigger() {
  curl -sS -f -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" \
    -H 'Content-Type: application/json' \
    -d '{"dag_run_id":"dag_changed-run","logical_date":"2026-11-15T00:00:00Z"}' \
    "$BASE/api/v2/dags/dag_changed/dagRuns"
}

dump() {
  local out="$1"
  {
    echo "run=$(psql_q "select state from dag_run where dag_id = 'dag_changed' and run_id = 'dag_changed-run'")"
    psql_q "select 'ti=' || ti.task_id || '|' || ti.region_index || '|' || coalesce(ti.state, 'null')
                   || '|' || ti.try_number || '|' || coalesce(v.version_number::text, 'null')
                   || '|' || ti.working_set || '|' || coalesce(ti.archived_reason, '-')
              from task_instance ti left join dag_version v on v.id = ti.dag_version_id
             where ti.dag_id = 'dag_changed'
             order by ti.task_id, ti.region_index, ti.try_number, ti.working_set"
  } > "$out"
}

run_side() {
  local side="$1" mode="$2"
  cp harness/scheduler/fixtures/dag_changed.py dags/dag_changed.py
  kill_own "target/debug/airflow-scheduler"
  sh scripts/db-reset.sh >/dev/null
  wait_parsed
  pause_others
  wait_worker
  if [ "$mode" = rust ]; then
    $COMPOSE stop airflow-scheduler >/dev/null 2>&1 || true
    sh scripts/run-rust-scheduler.sh > "$WORK/scheduler.log" 2>&1 &
    RUST_PIDS+=("$!")
    sleep 2
  else
    $COMPOSE start airflow-scheduler >/dev/null
  fi

  trigger
  # The run is RUNNING with its slow task while the Dag changes.
  wait_sql 1 "select count(*) from task_instance where dag_id = 'dag_changed' and task_id = 'slow' and state = 'running'"
  wait_sql running "select state from dag_run where dag_id = 'dag_changed' and run_id = 'dag_changed-run'"

  # V2: heavy deleted, extra added.
  cp harness/scheduler/fixtures/dag_changed_v2.py dags/dag_changed.py
  request_parse
  wait_versions 2
  wait_sql removed "select state from task_instance where dag_id = 'dag_changed' and task_id = 'heavy' and working_set"
  wait_sql 1 "select count(*) from task_instance where dag_id = 'dag_changed' and task_id = 'extra' and working_set"

  # V3: heavy back.
  cp harness/scheduler/fixtures/dag_changed_v3.py dags/dag_changed.py
  request_parse
  wait_versions 3
  wait_sql null "select coalesce(state, 'null') from task_instance where dag_id = 'dag_changed' and task_id = 'heavy' and working_set"
  # The restored task took part in the next decision: slow stays the only runnable one.

  dump "$WORK/$side"
  # The slow task is still running; the next side starts from a reset database, so kill it.
  $COMPOSE restart airflow-worker >/dev/null
}

run_side reference reference
run_side rust rust

cat "$WORK/reference"
if ! diff -u "$WORK/reference" "$WORK/rust"; then
  echo "Dag-changed task instances differ from the 3.4.1 scheduler" >&2
  exit 1
fi
# The edits were really seen: slow moved to the third version and heavy was restored.
grep -q '^ti=slow|-1|running|1|3|true|-$' "$WORK/reference"
grep -q '^ti=heavy|-1|null|0|2|true|-$' "$WORK/reference"
echo "RSU DAG CHANGED MATCHES"
