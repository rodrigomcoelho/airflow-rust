#!/usr/bin/env bash
# SC2 scheduler half: four mapped probes, created and scheduled by the components under test,
# A/B against 3.4.1.
#
#   - `mapped_scheduler_probe`: a literal expansion of 3, all instances succeed and the
#     downstream of the whole expansion runs.
#   - `mapped_fail_probe`: a literal expansion of 3 where the middle instance fails; the
#     downstream of the whole expansion ends upstream_failed and the run fails.
#   - `mapped_zero_probe`: a zero-length expansion in the middle of the Dag (an XCom upstream):
#     3.4.1 drops the placeholder and skips the downstream.
#   - `mapped_runtime_probe`: expansions whose length is only known at run time: a list XCom,
#     a cross product of two XComs, expand_kwargs over an XCom, a mapped producer, and a
#     mapped task group over an XCom.
#
# The four runs are triggered at once and waited for once. If a run does not finish, the script
# exits with an error instead of printing the rows.
#
#   harness/scheduler/mapped.sh            # reference API + reference scheduler
#   harness/scheduler/mapped.sh --rust     # Rust front door + native scheduler
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
P() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
PROBE_FILE="mapped_scheduler_probe"
SUCCESS_DAG="mapped_scheduler_probe"
SUCCESS_RUN="mapped_manual_1"
FAIL_DAG="mapped_fail_probe"
FAIL_RUN="mapped_fail_manual_1"
ZERO_DAG="mapped_zero_probe"
ZERO_RUN="mapped_zero_manual_1"
RUNTIME_DAG="mapped_runtime_probe"
RUNTIME_RUN="mapped_runtime_manual_1"
# Per-index dependency probes: <dag>:<run>.
INDEX_PROBES=(
  mapped_index_fail_probe:mapped_index_fail_manual_1
  mapped_index_skip_probe:mapped_index_skip_manual_1
  mapped_nested_probe:mapped_nested_manual_1
  mapped_all_done_probe:mapped_all_done_manual_1
  mapped_one_failed_probe:mapped_one_failed_manual_1
  mapped_setup_probe:mapped_setup_manual_1
  mapped_summary_probe:mapped_summary_manual_1
  mapped_index_runtime_probe:mapped_index_runtime_manual_1
  mapped_setup_runtime_probe:mapped_setup_runtime_manual_1
  mapped_nested_runtime_probe:mapped_nested_runtime_manual_1
  mapped_summary_runtime_probe:mapped_summary_runtime_manual_1
  mapped_branch_probe:mapped_branch_manual_1
  mapped_real_branch_probe:mapped_real_branch_manual_1
  mapped_outside_branch_probe:mapped_outside_branch_manual_1
  mapped_stale_branch_probe:mapped_stale_branch_manual_1
  mapped_nested_branch_probe:mapped_nested_branch_manual_1
  mapped_revise_probe:mapped_revise_manual_1
)
DAGS="('$SUCCESS_DAG', '$FAIL_DAG', '$ZERO_DAG', '$RUNTIME_DAG',
  'mapped_index_fail_probe', 'mapped_index_skip_probe', 'mapped_nested_probe',
  'mapped_all_done_probe', 'mapped_one_failed_probe', 'mapped_setup_probe',
  'mapped_summary_probe', 'mapped_index_runtime_probe', 'mapped_setup_runtime_probe',
  'mapped_nested_runtime_probe', 'mapped_summary_runtime_probe',
  'mapped_branch_probe', 'mapped_real_branch_probe', 'mapped_outside_branch_probe',
  'mapped_stale_branch_probe', 'mapped_nested_branch_probe',
  'mapped_revise_probe')"
RUNS="(('$SUCCESS_DAG', '$SUCCESS_RUN'), ('$FAIL_DAG', '$FAIL_RUN'), ('$ZERO_DAG', '$ZERO_RUN'), ('$RUNTIME_DAG', '$RUNTIME_RUN'),
  ('mapped_index_fail_probe', 'mapped_index_fail_manual_1'), ('mapped_index_skip_probe', 'mapped_index_skip_manual_1'),
  ('mapped_nested_probe', 'mapped_nested_manual_1'), ('mapped_all_done_probe', 'mapped_all_done_manual_1'),
  ('mapped_one_failed_probe', 'mapped_one_failed_manual_1'), ('mapped_setup_probe', 'mapped_setup_manual_1'),
  ('mapped_summary_probe', 'mapped_summary_manual_1'), ('mapped_index_runtime_probe', 'mapped_index_runtime_manual_1'),
  ('mapped_setup_runtime_probe', 'mapped_setup_runtime_manual_1'), ('mapped_nested_runtime_probe', 'mapped_nested_runtime_manual_1'),
  ('mapped_summary_runtime_probe', 'mapped_summary_runtime_manual_1'),
  ('mapped_branch_probe', 'mapped_branch_manual_1'),
  ('mapped_real_branch_probe', 'mapped_real_branch_manual_1'),
  ('mapped_outside_branch_probe', 'mapped_outside_branch_manual_1'),
  ('mapped_stale_branch_probe', 'mapped_stale_branch_manual_1'),
  ('mapped_nested_branch_probe', 'mapped_nested_branch_manual_1'))"
BASE="http://localhost:8080"
TOKEN="$(cat .dev-token)"
SCHED=""

cleanup() {
  [ -n "$SCHED" ] && kill "$SCHED" 2>/dev/null || true
  kill_own target/debug/run-original-stack
  rm -f "dags/$PROBE_FILE.py"
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
rm -f "dags/$PROBE_FILE.py"
cp "harness/scheduler/fixtures/$PROBE_FILE.py" "dags/$PROBE_FILE.py"
$COMPOSE restart airflow-dag-processor >/dev/null
for _ in $(seq 1 90); do
  [ "$(P "select count(*) from dag where dag_id in $DAGS")" = "21" ] && break
  sleep 2
done
[ "$(P "select count(*) from dag where dag_id in $DAGS")" = "21" ] || {
  echo "$PROBE_FILE was not parsed" >&2
  P "select filename || '|' || coalesce(stacktrace, '') from import_error" >&2 || true
  exit 1
}

$COMPOSE up -d airflow-worker >/dev/null 2>&1 || true
for _ in $(seq 1 60); do
  health=$(docker inspect -f '{{.State.Health.Status}}' airflow-original-airflow-worker-1 2>/dev/null || echo starting)
  [ "$health" = "healthy" ] && break
  sleep 2
done
P "update dag set is_paused = false where dag_id in $DAGS" >/dev/null

# The server under test goes first: the Rust front door brings the reference stack up, which would
# restart a scheduler stopped before it.
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  (PORT=18080 RUST_FALLBACK_LOG=/tmp/mapped-sched-fallback.log sh scripts/run-rust-server.sh \
    > /tmp/mapped-sched-front.log 2>&1 &)
  for _ in $(seq 1 150); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 2
  done
  [ "$code" = "200" ] || {
    echo "the Rust front door did not become healthy" >&2
    tail -20 /tmp/mapped-sched-front.log >&2 || true
    exit 1
  }
  BASE="http://localhost:18080"
fi

# No scheduler may touch the runs before the one under test: stop it and see it stopped.
$COMPOSE stop airflow-scheduler >/dev/null
for _ in $(seq 1 30); do
  [ "$(docker inspect -f '{{.State.Running}}' airflow-original-airflow-scheduler-1 2>/dev/null || echo false)" = "false" ] && break
  sleep 1
done
[ "$(docker inspect -f '{{.State.Running}}' airflow-original-airflow-scheduler-1 2>/dev/null || echo false)" = "false" ] || {
  echo "the reference scheduler did not stop" >&2
  exit 1
}

trigger() {
  local dag="$1" run="$2" status
  status=$(curl -sS -o /tmp/mapped-sched-trigger.json -w '%{http_code}' -X POST \
    -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$run\",\"logical_date\":\"2026-12-01T00:00:00Z\"}" \
    "$BASE/api/v2/dags/$dag/dagRuns")
  [ "$status" = "200" ] || {
    echo "trigger $dag/$run failed with $status: $(cat /tmp/mapped-sched-trigger.json)" >&2
    exit 1
  }
}
trigger "$SUCCESS_DAG" "$SUCCESS_RUN"
trigger "$FAIL_DAG" "$FAIL_RUN"
trigger "$ZERO_DAG" "$ZERO_RUN"
trigger "$RUNTIME_DAG" "$RUNTIME_RUN"
for probe in "${INDEX_PROBES[@]}"; do
  trigger "${probe%%:*}" "${probe##*:}"
done

if [ "$MODE" = "--rust" ]; then
  sh scripts/run-rust-scheduler.sh > /tmp/rust-scheduler.log 2>&1 &
  SCHED=$!
  echo "server=rust-front-door:$BASE scheduler=native-host-pid:$SCHED" >&2
else
  $COMPOSE start airflow-scheduler >/dev/null
  echo "server=python-apiserver:$BASE scheduler=reference-container" >&2
fi

open=""
for _ in $(seq 1 240); do
  open=$(P "select count(*) from dag_run where (dag_id, run_id) in $RUNS and (state is null or state not in ('success', 'failed'))")
  [ "$open" = "0" ] && break
  sleep 1
done
if [ "$open" != "0" ]; then
  P "select 'unfinished ' || dag_id || '/' || run_id || ' state=' || coalesce(state, 'null') || ' tis=' || (select string_agg(task_id || ':' || region_index || ':' || coalesce(state, 'null'), ',' order by task_id, region_index) from task_instance where dag_id = d.dag_id and run_id = d.run_id) from dag_run d where (dag_id, run_id) in $RUNS and (state is null or state not in ('success', 'failed'))" >&2
  if [ "$MODE" = "--rust" ]; then
    echo "--- rust front door log ---" >&2
    tail -40 /tmp/mapped-sched-front.log >&2 || true
    echo "--- rust scheduler log ---" >&2
    tail -40 /tmp/rust-scheduler.log >&2 || true
  else
    echo "--- reference apiserver log ---" >&2
    $COMPOSE logs --no-color --tail 40 airflow-apiserver >&2 || true
    echo "--- reference scheduler log ---" >&2
    $COMPOSE logs --no-color --tail 40 airflow-scheduler >&2 || true
  fi
  exit 1
fi

echo "scheduler_job=$(P "select hostname || '|' || job_type || '|' || state from job where job_type = 'SchedulerJob' order by id desc limit 1")" >&2

# Revise probe: shrink/grow after a clear, and index 0 cleared before a grow.
revise_clear() {
  local body="$1" status
  # Clear through the reference API: the Rust front door does not support mapped-instance clears.
  status=$(curl -sS -o /tmp/mapped-revise-clear.json -w '%{http_code}' -X POST \
    -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d "$body" \
    "http://localhost:8080/api/v2/dags/mapped_revise_probe/clearTaskInstances")
  [ "$status" = "200" ] || {
    echo "clear mapped_revise_probe failed with $status: $(cat /tmp/mapped-revise-clear.json)" >&2
    exit 1
  }
}
wait_revise() {
  local open
  for _ in $(seq 1 240); do
    open=$(P "select count(*) from dag_run where dag_id = 'mapped_revise_probe' and run_id = 'mapped_revise_manual_1' and (state is null or state not in ('success', 'failed'))")
    [ "$open" = "0" ] && break
    sleep 1
  done
  [ "$open" = "0" ] || {
    echo "mapped_revise_probe did not finish after clear" >&2
    P "select task_id || ':' || region_index || ':' || coalesce(state,'null') || ':' || try_number from task_instance where dag_id = 'mapped_revise_probe' and run_id = 'mapped_revise_manual_1' order by task_id, region_index" >&2 || true
    exit 1
  }
}
# Case 3: clear index 0 of grow_cleared_out before the producer grows.
revise_clear '{"dry_run":false,"only_failed":false,"dag_run_id":"mapped_revise_manual_1","task_ids":[["grow_cleared_out",0]],"include_downstream":false,"include_upstream":false,"reset_dag_runs":true}'
wait_revise
# Clear each producer together with one mapped index so the scheduler revises (not a whole-task expansion).
revise_clear '{"dry_run":false,"only_failed":false,"dag_run_id":"mapped_revise_manual_1","task_ids":["shrink_src",["shrink_out",0]],"include_downstream":false,"include_upstream":false,"reset_dag_runs":true}'
revise_clear '{"dry_run":false,"only_failed":false,"dag_run_id":"mapped_revise_manual_1","task_ids":["grow_src",["grow_out",0]],"include_downstream":false,"include_upstream":false,"reset_dag_runs":true}'
revise_clear '{"dry_run":false,"only_failed":false,"dag_run_id":"mapped_revise_manual_1","task_ids":["grow_cleared_src",["grow_cleared_out",0]],"include_downstream":false,"include_upstream":false,"reset_dag_runs":true}'
wait_revise

# A probe that never branches proves nothing even when both sides agree: require the state each
# one exists to test, on the original side first. `try` is checked only when given.
expect_ti() {
  local dag="$1" run="$2" task="$3" index="$4" state="$5" try="${6:-}" actual actual_state actual_try
  actual=$(P "select coalesce(state, 'null') || ':' || try_number from task_instance \
     where dag_id = '$dag' and run_id = '$run' and task_id = '$task' \
       and region_index = $index and working_set")
  actual_state="${actual%%:*}"
  actual_try="${actual#*:}"
  [ "$actual_state" = "$state" ] && [ -z "$try" -o "$actual_try" = "$try" ] || {
    echo "expected $dag/$run ${task}[${index}] '$state' try '${try:-any}', got '$actual'" >&2
    exit 1
  }
}

# mapped_real_branch_probe: index 0 (number 1) follows left, index 1 follows right.
expect_ti mapped_real_branch_probe mapped_real_branch_manual_1 group.left 0 success
expect_ti mapped_real_branch_probe mapped_real_branch_manual_1 group.right 0 skipped
expect_ti mapped_real_branch_probe mapped_real_branch_manual_1 group.right 1 success
expect_ti mapped_real_branch_probe mapped_real_branch_manual_1 group.left 1 skipped
# mapped_nested_branch_probe: each expand input resolves its own field from the flat index
# (index % length), so n is 1 at indexes 1 and 3: neighbours in one outer group decide
# differently, right at 0 and 2, left at 1 and 3.
for index in 0 2; do
  expect_ti mapped_nested_branch_probe mapped_nested_branch_manual_1 outer.inner.right "$index" success
  expect_ti mapped_nested_branch_probe mapped_nested_branch_manual_1 outer.inner.left "$index" skipped
done
for index in 1 3; do
  expect_ti mapped_nested_branch_probe mapped_nested_branch_manual_1 outer.inner.left "$index" success
  expect_ti mapped_nested_branch_probe mapped_nested_branch_manual_1 outer.inner.right "$index" skipped
done
# mapped_stale_branch_probe: the retried gate finished and the second answer decided.
expect_ti mapped_stale_branch_probe mapped_stale_branch_manual_1 group.gate 0 success 2
expect_ti mapped_stale_branch_probe mapped_stale_branch_manual_1 group.right 0 success
expect_ti mapped_stale_branch_probe mapped_stale_branch_manual_1 group.left 0 skipped
# mapped_outside_branch_probe: the unmapped branch follows elsewhere, the in-group rows skip.
expect_ti mapped_outside_branch_probe mapped_outside_branch_manual_1 elsewhere -1 success
expect_ti mapped_outside_branch_probe mapped_outside_branch_manual_1 group.inside 0 skipped
expect_ti mapped_outside_branch_probe mapped_outside_branch_manual_1 group.inside 1 skipped

# mapped_revise_probe: revision after producer clear (shrink/grow/cleared index 0).
expect_ti mapped_revise_probe mapped_revise_manual_1 shrink_out 3 removed 1
expect_ti mapped_revise_probe mapped_revise_manual_1 shrink_out 0 success 2
expect_ti mapped_revise_probe mapped_revise_manual_1 shrink_out 2 success 1
expect_ti mapped_revise_probe mapped_revise_manual_1 grow_out 2 success 1
expect_ti mapped_revise_probe mapped_revise_manual_1 grow_out 0 success 2
expect_ti mapped_revise_probe mapped_revise_manual_1 grow_cleared_out 2 success 1
expect_ti mapped_revise_probe mapped_revise_manual_1 grow_cleared_out 0 success 3

dump() {
  local dag="$1" run="$2"
  printf '### %s/%s\n' "$dag" "$run"
  echo "run=$(P "select coalesce(state, 'null') || '|' || run_type from dag_run where dag_id = '$dag' and run_id = '$run'")"
  echo "tis=$(P "select string_agg(task_id || ':' || region_index || ':' || coalesce(state, 'null') || ':' || try_number || ':' || max_tries || ':' || (end_date is not null), ',' order by task_id, region_index, try_number) from task_instance where dag_id = '$dag' and run_id = '$run'")"
  echo "regions=$(P "select string_agg(node_id || ':' || coalesce(parent_region_index::text, '-'), ',' order by node_id) from dynamic_region where dag_id = '$dag' and run_id = '$run'")"
  echo "xcom=$(P "select string_agg(key || '=' || value::text, ',' order by key) from xcom_v2 x join task_instance t on t.id = x.task_instance_id where t.dag_id = '$dag' and t.run_id = '$run' and t.task_id like 'consume%'")"
  # Column by column: the promoted placeholder (index 0) and a created instance (index 1) of a
  # run-time expansion. Ids, dates and the random carrier are masked; a date column is kept as
  # set/not-set, and hostname/unixname as "same as index 0" so the scheduler's own environment
  # does not leak into the comparison. The columns the run fills in later (duration, external id,
  # owning job, pid, heartbeat) and executor_config (a pickled empty dict on both sides; only
  # Python emits MEMOIZE) are masked too.
  if [ "$dag" = "$RUNTIME_DAG" ]; then
    local full
    full=$(P "
      select string_agg(
        (to_jsonb(ti)
           - 'id' - 'region_id' - 'dag_version_id' - 'context_carrier'
           - 'start_date' - 'end_date' - 'queued_dttm' - 'scheduled_dttm' - 'updated_at'
           - 'pid' - 'last_heartbeat_at' - 'hostname' - 'unixname'
           - 'duration' - 'external_executor_id' - 'queued_by_job_id' - 'executor_config'
           || jsonb_build_object(
                'start_set', ti.start_date is not null,
                'queued_set', ti.queued_dttm is not null,
                'scheduled_set', ti.scheduled_dttm is not null,
                'updated_set', ti.updated_at is not null,
                'carrier_typed', ti.context_carrier ? '__type',
                'hostname_set', ti.hostname is not null and ti.hostname <> '',
                'unixname_set', ti.unixname is not null and ti.unixname <> ''))::text,
        E'\n' order by region_index, try_number)
      from task_instance ti
      where dag_id = '$dag' and run_id = '$run' and task_id = 'value' and region_index in (0, 1)")
    printf 'full=%s\n' "$full"
  fi
}
dump "$SUCCESS_DAG" "$SUCCESS_RUN"
dump "$FAIL_DAG" "$FAIL_RUN"
dump "$ZERO_DAG" "$ZERO_RUN"
dump "$RUNTIME_DAG" "$RUNTIME_RUN"
for probe in "${INDEX_PROBES[@]}"; do
  dump "${probe%%:*}" "${probe##*:}"
done
