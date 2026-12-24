#!/usr/bin/env bash
# SC1 gate: run the same corpus under the 3.4.1 scheduler and the native one.
# All runs of every corpus Dag are started at once, waited once; then one Dag is
# edited and its second run triggered, and the final dag_run/task_instance rows
# must match (the comparison must not be empty).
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

# dag|run_id|logical_date, all triggered together.
RUN_SPECS='sc1_chain|sc1_chain-1|2026-11-15T00:00:00Z
sc1_rules|sc1_rules-1|2026-11-15T00:00:00Z
sc1_setup|sc1_setup-1|2026-11-15T00:00:00Z
sc1_past|sc1_past-1|2026-11-01T00:00:00Z
sc1_past|sc1_past-2|2026-11-01T01:00:00Z
sc1_past|sc1_past-3|2026-11-01T02:00:00Z
sc1_retry|sc1_retry-1|2026-11-15T00:00:00Z
sc1_timeout|sc1_timeout-1|2026-11-15T00:00:00Z
sc1_empty|sc1_empty-1|2026-11-15T00:00:00Z
sc1_edited|sc1_edited-1|2026-11-15T00:00:00Z'
EXPECTED_DAGS=8
FIRST_BATCH_RUNS=10
EXPECTED_RUNS=11

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
redis_cli() { $COMPOSE exec -T redis redis-cli -n 0 --raw "$@" < /dev/null | tr -d '\r'; }

cleanup() {
  local rc=$?
  if [ "$rc" -ne 0 ]; then
    rm -rf /tmp/sc1-diagnostics
    cp -R "$WORK" /tmp/sc1-diagnostics 2>/dev/null || true
    echo "diagnostics kept in /tmp/sc1-diagnostics" >&2
  fi
  for pid in ${RUST_PIDS[@]+"${RUST_PIDS[@]}"}; do kill "$pid" 2>/dev/null || true; done
  kill_own "target/debug/airflow-worker"
  kill_own "target/debug/airflow-scheduler"
  kill_own "target/debug/airflow-execution"
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
  rm -f dags/core_state.py dags/core_state_edited.py
  rm -rf "$WORK"
}
trap cleanup EXIT

# The first version of the corpus, installed at the start of each side: the edited side must
# not leak into the next one.
install_corpus() {
  cp harness/scheduler/fixtures/core_state.py dags/core_state.py
  cp harness/scheduler/fixtures/core_state_edited.py dags/core_state_edited.py
}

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

trigger_one() {
  curl -sS -f -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" \
    -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$2\",\"logical_date\":\"$3\"}" \
    "$BASE/api/v2/dags/$1/dagRuns"
}

trigger_all() {
  local dag run logical
  while IFS='|' read -r dag run logical; do
    trigger_one "$dag" "$run" "$logical"
  done <<< "$RUN_SPECS"
}

wait_runs() {
  local expected="$1" total="" pending=""
  for _ in $(seq 1 420); do
    total=$(psql_q "select count(*) from dag_run where dag_id like 'sc1\_%'")
    pending=$(psql_q "select count(*) from dag_run where dag_id like 'sc1\_%' and state in ('queued', 'running')")
    [ "$total" = "$expected" ] && [ "$pending" = "0" ] && return 0
    sleep 1
  done
  echo "runs did not settle: total=${total:-?} pending=${pending:-?}" >&2
  psql_q "select dag_id, run_id, state from dag_run where dag_id like 'sc1\_%' order by dag_id, run_id" >&2
  return 1
}

# A Dag edited between two runs: the second run must be scheduled from the newest stored
# version (serialized_dag keeps one row per dag_version), never from an arbitrary row.
edit_and_rerun() {
  cp harness/scheduler/fixtures/core_state_edited_v2.py dags/core_state_edited.py
  local versions=""
  for _ in $(seq 1 300); do
    versions=$(psql_q "select count(*) from serialized_dag where dag_id = 'sc1_edited'")
    [ "${versions:-0}" -ge 2 ] && break
    sleep 2
  done
  if [ "${versions:-0}" -lt 2 ]; then
    echo "the edited Dag was not reparsed ($versions versions)" >&2
    return 1
  fi
  trigger_one sc1_edited sc1_edited-2 2026-11-16T00:00:00Z
  wait_runs "$EXPECTED_RUNS"
}

# Normalised rows: only the deterministic columns (state and identity), never dates,
# durations, hostnames or job/executor ids.
dump() {
  local out="$1"
  psql_q "select dag_id || '|' || run_id || '|' || coalesce(state, 'null') || '|' || run_type || '|' || logical_date
            from dag_run where dag_id like 'sc1\_%' order by dag_id, run_id" > "$out.runs"
  # The attempt's state and the null-ness of its dates/duration (set_state fills them).
  psql_q "select dag_id || '|' || task_id || '|' || region_index || '|' || coalesce(state, 'null')
                 || '|' || try_number || '|' || queue || '|' || pool
                 || '|' || case when start_date is null then 'start-null' else 'start-set' end
                 || '|' || case when end_date is null then 'end-null' else 'end-set' end
                 || '|' || case when duration is null then 'dur-null' else 'dur-set' end
            from task_instance where dag_id like 'sc1\_%'
           order by dag_id, task_id, region_index, try_number, coalesce(state, '')" > "$out.tis"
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
  install_corpus
  # A Rust scheduler or worker left by an aborted run must not share this side.
  kill_own "target/debug/airflow-worker"
  kill_own "target/debug/airflow-scheduler"
  sh scripts/db-reset.sh >/dev/null
  wait_parsed "$EXPECTED_DAGS"
  pause_others
  $COMPOSE up -d airflow-worker >/dev/null 2>&1 || true
  wait_worker
  trigger_all
  wait_runs "$FIRST_BATCH_RUNS"
  edit_and_rerun
  dump "$WORK/reference"
}

run_rust() {
  install_corpus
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
  wait_runs "$FIRST_BATCH_RUNS"
  edit_and_rerun
  dump "$WORK/rust"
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
