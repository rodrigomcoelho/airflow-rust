#!/usr/bin/env bash
# RSU gate: a Dag with max_consecutive_failed_dag_runs=2 pauses after two failed runs under
# the 3.4.1 scheduler and under the native one; the dag row, the paused log row and a third
# run that must stay queued are compared.
#
#   harness/scheduler/auto-pause.sh
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
BASE="http://localhost:8080"
TOKEN="$(cat .dev-token)"
WORK="$(mktemp -d)"
RUST_PIDS=()

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }

cleanup() {
  local rc=$?
  if [ "$rc" -ne 0 ]; then
    rm -rf /tmp/rsu-auto-pause-diagnostics
    cp -R "$WORK" /tmp/rsu-auto-pause-diagnostics 2>/dev/null || true
    echo "diagnostics kept in /tmp/rsu-auto-pause-diagnostics" >&2
  fi
  for pid in ${RUST_PIDS[@]+"${RUST_PIDS[@]}"}; do kill "$pid" 2>/dev/null || true; done
  kill_own "target/debug/airflow-scheduler"
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
  rm -f dags/auto_pause.py
  rm -rf "$WORK"
}
trap cleanup EXIT

wait_parsed() {
  for _ in $(seq 1 150); do
    [ "$(psql_q "select count(*) from dag where dag_id = 'auto_pause'")" = "1" ] && return 0
    sleep 2
  done
  echo "the dag-processor did not parse auto_pause" >&2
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

# Only auto_pause may create runs, and it starts unpaused and not draining.
pause_others() {
  psql_q "update dag set is_paused = true where dag_id <> 'auto_pause'" >/dev/null
  psql_q "update dag set is_paused = false, is_draining = false where dag_id = 'auto_pause'" >/dev/null
}

trigger() {
  curl -sS -f -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" \
    -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"auto_pause-$1\",\"logical_date\":\"$2\"}" \
    "$BASE/api/v2/dags/auto_pause/dagRuns"
}

wait_failed() {
  local failed=""
  for _ in $(seq 1 300); do
    failed=$(psql_q "select count(*) from dag_run where dag_id = 'auto_pause' and state = 'failed'")
    [ "$failed" = "$1" ] && return 0
    sleep 1
  done
  echo "only $failed of $1 runs failed" >&2
  psql_q "select run_id || '|' || coalesce(state, 'null') from dag_run where dag_id = 'auto_pause'" >&2
  return 1
}

# One failing run at a time, so the second check is the one that pauses: the first sees one
# failed run (below the limit), the second sees two.
run_side() {
  local side="$1"
  local out="$WORK/$side"
  trigger 1 2026-11-15T00:00:00Z
  wait_failed 1
  trigger 2 2026-11-16T00:00:00Z
  wait_failed 2

  # A run queued after the pause must never start.
  trigger 3 2026-11-17T00:00:00Z
  for _ in $(seq 1 60); do
    [ "$(psql_q "select count(*) from dag_run where dag_id = 'auto_pause' and run_id = 'auto_pause-3'")" = "1" ] && break
    sleep 1
  done
  sleep 5

  {
    echo "dag=$(psql_q "select is_paused || '|' || is_draining from dag where dag_id = 'auto_pause'")"
    echo "runs=$(psql_q "select string_agg(run_id || '=' || coalesce(state, 'null'), ',' order by run_after, id) from dag_run where dag_id = 'auto_pause'")"
    echo "paused_logs=$(psql_q "select count(*) from log where dag_id = 'auto_pause' and event = 'paused'")"
    psql_q "select 'log=' || event || '|' || owner || '|' || owner_display_name || '|' || extra from log where dag_id = 'auto_pause' and event = 'paused' order by id"
  } > "$out"
}

run_reference() {
  psql_q "select 1" >/dev/null
  $COMPOSE start airflow-scheduler >/dev/null
  run_side reference
}

run_rust() {
  $COMPOSE stop airflow-scheduler >/dev/null 2>&1 || true
  kill_own "target/debug/airflow-scheduler"
  sh scripts/run-rust-scheduler.sh > "$WORK/scheduler.log" 2>&1 &
  RUST_PIDS+=("$!")
  sleep 2
  run_side rust
}

cp harness/scheduler/fixtures/auto_pause.py dags/auto_pause.py
sh scripts/db-reset.sh >/dev/null
wait_parsed
pause_others
wait_worker
run_reference

sh scripts/db-reset.sh >/dev/null
wait_parsed
pause_others
run_rust

cat "$WORK/reference"
if ! diff -u "$WORK/reference" "$WORK/rust"; then
  echo "auto-pause behaviour differs from the 3.4.1 scheduler" >&2
  exit 1
fi
grep -q '^dag=true|false$' "$WORK/reference"
grep -q '^paused_logs=1$' "$WORK/reference"
grep -q 'auto_pause-3=queued' "$WORK/reference"
echo "RSU AUTO PAUSE MATCHES"
