#!/usr/bin/env bash
# SC1 gate: run the same corpus under the 3.4.1 scheduler and the native one.
# All runs of every corpus Dag are started at once, waited once, and the final
# dag_run/task_instance rows must match (the comparison must not be empty).
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

BASE="http://localhost:8080"
TOKEN="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(mktemp -d)"
RUST_PIDS=()

# dag|run_id|logical_date, all triggered together.
RUN_SPECS='sc1_chain|sc1_chain-1|2026-11-15T00:00:00Z
sc1_rules|sc1_rules-1|2026-11-15T00:00:00Z
sc1_setup|sc1_setup-1|2026-11-15T00:00:00Z
sc1_past|sc1_past-1|2026-11-01T00:00:00Z
sc1_past|sc1_past-2|2026-11-01T01:00:00Z
sc1_past|sc1_past-3|2026-11-01T02:00:00Z
sc1_retry|sc1_retry-1|2026-11-15T00:00:00Z
sc1_timeout|sc1_timeout-1|2026-11-15T00:00:00Z
sc1_empty|sc1_empty-1|2026-11-15T00:00:00Z'
EXPECTED_DAGS=7
EXPECTED_RUNS=9

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
redis_cli() { $COMPOSE exec -T redis redis-cli -n 0 --raw "$@" < /dev/null | tr -d '\r'; }

cleanup() {
  for pid in ${RUST_PIDS[@]+"${RUST_PIDS[@]}"}; do kill "$pid" 2>/dev/null || true; done
  kill_own "target/debug/airflow-worker"
  kill_own "target/debug/airflow-scheduler"
  kill_own "target/debug/airflow-execution"
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
  rm -f dags/core_state.py
  rm -rf "$WORK"
}
trap cleanup EXIT

cp harness/scheduler/fixtures/core_state.py dags/core_state.py

wait_parsed() {
  local seen=""
  for _ in $(seq 1 150); do
    seen=$(psql_q "select count(*) from dag where dag_id like 'sc1\_%'")
    [ "$seen" = "$1" ] && return 0
    sleep 2
  done
  echo "the dag-processor parsed $seen of $1 SC1 corpus Dags" >&2
  psql_q "select filename || ': ' || stacktrace from import_error" >&2 || true
  return 1
}

pause_others() {
  # Only the corpus may create runs; the seeded Dags would add noise to the comparison.
  psql_q "update dag set is_paused = true where dag_id not like 'sc1\_%'" >/dev/null
  psql_q "update dag set is_paused = false where dag_id like 'sc1\_%'" >/dev/null
}

trigger_all() {
  local dag run logical
  while IFS='|' read -r dag run logical; do
    curl -sS -f -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" \
      -H 'Content-Type: application/json' \
      -d "{\"dag_run_id\":\"$run\",\"logical_date\":\"$logical\"}" \
      "$BASE/api/v2/dags/$dag/dagRuns"
  done <<< "$RUN_SPECS"
}

wait_runs() {
  local total="" pending=""
  for _ in $(seq 1 420); do
    total=$(psql_q "select count(*) from dag_run where dag_id like 'sc1\_%'")
    pending=$(psql_q "select count(*) from dag_run where dag_id like 'sc1\_%' and state in ('queued', 'running')")
    [ "$total" = "$EXPECTED_RUNS" ] && [ "$pending" = "0" ] && return 0
    sleep 1
  done
  echo "runs did not settle: total=${total:-?} pending=${pending:-?}" >&2
  psql_q "select dag_id, run_id, state from dag_run where dag_id like 'sc1\_%' order by dag_id, run_id" >&2
  return 1
}

# Normalised rows: only the deterministic columns (state and identity), never dates,
# durations, hostnames or job/executor ids.
dump() {
  local out="$1"
  psql_q "select dag_id || '|' || run_id || '|' || coalesce(state, 'null') || '|' || run_type || '|' || logical_date
            from dag_run where dag_id like 'sc1\_%' order by dag_id, run_id" > "$out.runs"
  psql_q "select dag_id || '|' || task_id || '|' || region_index || '|' || coalesce(state, 'null') || '|' || try_number || '|' || queue || '|' || pool
            from task_instance where dag_id like 'sc1\_%' order by dag_id, task_id, region_index" > "$out.tis"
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

run_reference() {
  sh scripts/db-reset.sh >/dev/null
  wait_parsed "$EXPECTED_DAGS"
  pause_others
  $COMPOSE up -d airflow-worker >/dev/null 2>&1 || true
  wait_worker
  trigger_all
  wait_runs
  dump "$WORK/reference"
}

run_rust() {
  sh scripts/db-reset.sh >/dev/null
  wait_parsed "$EXPECTED_DAGS"
  pause_others
  $COMPOSE stop airflow-scheduler >/dev/null 2>&1 || true
  $COMPOSE kill airflow-worker >/dev/null 2>&1 || true
  kill_own "target/debug/airflow-worker"
  kill_own "target/debug/airflow-scheduler"
  redis_cli FLUSHDB >/dev/null

  sh scripts/run-rust-scheduler.sh > "$WORK/scheduler.log" 2>&1 &
  RUST_PIDS+=("$!")
  target/debug/airflow-worker > "$WORK/worker.log" 2>&1 &
  RUST_PIDS+=("$!")
  sleep 2

  trigger_all
  wait_runs
  dump "$WORK/rust"

  # The scheduler's unsupported-feature warnings survive a Dag reparse: the dag-processor
  # only deletes its own four warning types (plan condition 9).
  local warnings before reparsed after
  warnings=$(psql_q "select count(*) from dag_warning where warning_type = 'scheduler unsupported feature'")
  [ "$warnings" -ge 1 ] || {
    echo "expected the fail_fast warning, found $warnings" >&2
    psql_q "select dag_id, warning_type from dag_warning order by 1,2" >&2 || true
    psql_q "select dag_id, is_stale from dag where dag_id like 'sc1\_%' order by 1" >&2 || true
    exit 1
  }
  before=$(psql_q "select max(last_parsed_time) from dag where dag_id like 'sc1\_%'")
  echo "# reparse" >> dags/core_state.py
  reparsed=0
  for _ in $(seq 1 120); do
    reparsed=$(psql_q "select count(*) from dag where dag_id like 'sc1\_%' and last_parsed_time > '$before'")
    [ "$reparsed" = "$EXPECTED_DAGS" ] && break
    sleep 1
  done
  [ "$reparsed" = "$EXPECTED_DAGS" ] || {
    echo "the dag-processor did not reparse the corpus after the change" >&2
    exit 1
  }
  after=$(psql_q "select count(*) from dag_warning where warning_type = 'scheduler unsupported feature'")
  [ "$after" = "$warnings" ] || {
    echo "a Dag reparse deleted the scheduler's warnings ($warnings -> $after)" >&2
    exit 1
  }
}

run_reference
run_rust

for side in reference rust; do
  runs=$(wc -l < "$WORK/$side.runs" | tr -d ' ')
  tis=$(wc -l < "$WORK/$side.tis" | tr -d ' ')
  if [ "$runs" != "$EXPECTED_RUNS" ] || [ "$tis" -lt "$EXPECTED_RUNS" ]; then
    echo "the $side comparison is empty or short: $runs runs, $tis task instances" >&2
    exit 1
  fi
done

if ! diff -u "$WORK/reference.runs" "$WORK/rust.runs"; then
  echo "dag_run rows differ from the 3.4.1 scheduler" >&2
  exit 1
fi
if ! diff -u "$WORK/reference.tis" "$WORK/rust.tis"; then
  echo "task_instance rows differ from the 3.4.1 scheduler" >&2
  exit 1
fi

echo "SC1 CORE STATE MATCHES ($(wc -l < "$WORK/reference.runs" | tr -d ' ') runs, $(wc -l < "$WORK/reference.tis" | tr -d ' ') task instances)"
