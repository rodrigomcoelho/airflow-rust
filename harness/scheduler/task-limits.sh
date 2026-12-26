#!/usr/bin/env bash
# SC3 gate: one scheduled corpus with full pools, multi-slot tasks, over-total requests,
# include_deferred, per-run max_active_tasks, per-task limits (mapped regions included) and a
# paused Dag. The 3.4.1 scheduler and the native one run it separately; the states they leave
# (which instances were queued, and which were not) must match.
#
# The instances are created by the reference scheduler, then set to the designed states by
# SQL before the observation window: no worker runs here, so queued stays queued and the
# settled state is the cumulative result of the scheduler's passes.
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
RUNS='sc3_starve|run_1
sc3_slots|run_1
sc3_over|run_1
sc3_deferred|run_1
sc3_dagrun|run_a
sc3_dagrun|run_b
sc3_task_dag|run_a
sc3_task_dag|run_b
sc3_task_run|run_1
sc3_paused|run_1
sc3_loop|run_1
sc3_loop_other|run_1'

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
redis_cli() { $COMPOSE exec -T redis redis-cli -n 0 --raw "$@" < /dev/null | tr -d '\r'; }

cleanup() {
  local rc=$?
  if [ "$rc" -ne 0 ]; then
    rm -rf /tmp/sc3-diagnostics
    cp -R "$WORK" /tmp/sc3-diagnostics 2>/dev/null || true
    echo "diagnostics kept in /tmp/sc3-diagnostics" >&2
  fi
  for pid in ${RUST_PIDS[@]+"${RUST_PIDS[@]}"}; do kill "$pid" 2>/dev/null || true; done
  kill_own "target/debug/airflow-scheduler"
  kill_own "target/debug/airflow-worker"
  $COMPOSE start airflow-scheduler airflow-worker airflow-triggerer >/dev/null 2>&1 || true
  rm -f dags/sc3_task_limits.py
  rm -rf "$WORK"
}
trap cleanup EXIT

cp harness/scheduler/fixtures/task_limits.py dags/sc3_task_limits.py

wait_parsed() {
  local seen=""
  for _ in $(seq 1 150); do
    seen=$(psql_q "select count(*) from dag where dag_id like 'sc3\_%'")
    [ "$seen" = "10" ] && return 0
    sleep 2
  done
  echo "the dag-processor parsed $seen of 10 SC3 corpus Dags" >&2
  psql_q "select filename || ': ' || stacktrace from import_error" >&2 || true
  return 1
}

trigger() { # dag run logical
  curl -sS -f -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" \
    -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$2\",\"logical_date\":\"$3\"}" \
    "$BASE/api/v2/dags/$1/dagRuns"
}

wait_instances() {
  local runs=""
  for _ in $(seq 1 90); do
    runs=$(psql_q "select count(distinct dag_id || '|' || run_id) from task_instance where dag_id like 'sc3\_%'")
    [ "$runs" = "12" ] && return 0
    sleep 2
  done
  echo "the scheduler created instances for $runs of 12 runs" >&2
  return 1
}

seed_pools() {
  psql_q "insert into slot_pool (pool, slots, description, include_deferred)
          values ('full_pool', 1, '', false), ('slots_pool', 3, '', false),
                 ('tiny_pool', 1, '', false), ('defer_pool', 3, '', true),
                 ('plain_pool', 3, '', false)
          on conflict (pool) do update set slots = excluded.slots,
                                           include_deferred = excluded.include_deferred" >/dev/null
}

# The designed states, applied atomically once the instances exist: every instance success,
# then the ones each case needs. The filler runs are `success` so no scheduler adopts their
# running/queued/deferred instances (the adoption joins the run state).
set_states() {
  psql_q "
    update task_instance ti
       set state = 'success', start_date = now(), end_date = now(),
           queued_by_job_id = null, queued_dttm = null, external_executor_id = null
     where ti.dag_id like 'sc3\_%';
    update dag_run
       set state = 'running', start_date = coalesce(start_date, now()), conf = coalesce(conf, '{}'::jsonb)
     where dag_id like 'sc3\_%';

    insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date, conf)
    values
      (nextval('dag_run_id_seq'), 'sc3_starve', 'filler', 'manual', now(), 'success', now() - interval '1 day', '{}'),
      (nextval('dag_run_id_seq'), 'sc3_slots', 'filler', 'manual', now(), 'success', now() - interval '1 day', '{}'),
      (nextval('dag_run_id_seq'), 'sc3_deferred', 'filler', 'manual', now(), 'success', now() - interval '1 day', '{}');
    insert into task_instance (id, task_id, dag_id, run_id, region_id, region_index,
                               try_number, max_tries, pool, pool_slots, queue, state,
                               working_set, priority_weight)
    values
      (gen_random_uuid(), 'filler', 'sc3_starve', 'filler', '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'full_pool', 1, 'default', 'running', true, 0),
      (gen_random_uuid(), 'filler', 'sc3_slots', 'filler', '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'slots_pool', 2, 'default', 'running', true, 0),
      (gen_random_uuid(), 'f1', 'sc3_deferred', 'filler', '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'defer_pool', 2, 'default', 'deferred', true, 0),
      (gen_random_uuid(), 'f2', 'sc3_deferred', 'filler', '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'defer_pool', 2, 'default', 'deferred', true, 0),
      (gen_random_uuid(), 'f3', 'sc3_deferred', 'filler', '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'plain_pool', 2, 'default', 'deferred', true, 0),
      (gen_random_uuid(), 'f4', 'sc3_deferred', 'filler', '00000000-0000-0000-0000-000000000000'::uuid, -1, 1, 0, 'plain_pool', 2, 'default', 'deferred', true, 0);

    update task_instance set state = 'scheduled', pool = 'full_pool', priority_weight = 100
     where dag_id = 'sc3_starve' and run_id = 'run_1' and task_id ~ '^t(0[1-9]|1[0-6])$';
    update task_instance set state = 'scheduled', pool = 'default_pool', priority_weight = 1
     where dag_id = 'sc3_starve' and run_id = 'run_1' and task_id ~ '^t(1[7-9]|20)$';

    update task_instance set state = 'scheduled', pool = 'slots_pool', pool_slots = 2, priority_weight = 100
     where dag_id = 'sc3_slots' and task_id = 'two';
    update task_instance set state = 'scheduled', pool = 'slots_pool', pool_slots = 1, priority_weight = 1
     where dag_id = 'sc3_slots' and task_id = 'one';

    update task_instance set state = 'scheduled', pool = 'tiny_pool', pool_slots = 2
     where dag_id = 'sc3_over' and task_id = 'over';

    update task_instance set state = 'scheduled', pool = 'defer_pool'
     where dag_id = 'sc3_deferred' and task_id = 'deferred';
    update task_instance set state = 'scheduled', pool = 'plain_pool'
     where dag_id = 'sc3_deferred' and task_id = 'plain';

    update task_instance set state = 'running'
     where dag_id = 'sc3_dagrun' and run_id = 'run_a';
    update task_instance set state = 'scheduled'
     where dag_id = 'sc3_dagrun' and run_id = 'run_b';

    update task_instance set state = 'running'
     where dag_id = 'sc3_task_dag' and run_id = 'run_a';
    update task_instance set state = 'scheduled'
     where dag_id = 'sc3_task_dag' and run_id = 'run_b';

    insert into task_instance (id, task_id, dag_id, run_id, region_id, region_index,
                               try_number, max_tries, pool, pool_slots, queue, state,
                               working_set, priority_weight, dag_version_id)
    select gen_random_uuid(), task_id, dag_id, run_id, region_id, 1, try_number, max_tries,
           pool, pool_slots, queue, 'scheduled', true, priority_weight, dag_version_id
      from task_instance
     where dag_id = 'sc3_task_run' and region_index = -1;
    update task_instance set region_index = 0, state = 'running'
     where dag_id = 'sc3_task_run' and region_index = -1;

    -- sc3_loop: nineteen scheduled regions of a task with max_active_tis_per_dag = 1 plus
    -- one running region. max_tis is 16, so the first query only sees them; the free tasks
    -- of sc3_loop_other can only be queued by a second query.
    insert into task_instance (id, task_id, dag_id, run_id, region_id, region_index,
                               try_number, max_tries, pool, pool_slots, queue, state,
                               working_set, priority_weight, dag_version_id)
    select gen_random_uuid(), task_id, dag_id, run_id, region_id, i, try_number, max_tries,
           pool, pool_slots, queue, 'scheduled', true, 100, dag_version_id
      from task_instance, generate_series(1, 19) i
     where dag_id = 'sc3_loop' and region_index = -1;
    update task_instance set region_index = 0, state = 'running'
     where dag_id = 'sc3_loop' and region_index = -1;
    update task_instance set state = 'scheduled', priority_weight = 1
     where dag_id = 'sc3_loop_other';

    update task_instance set state = 'scheduled'
     where dag_id = 'sc3_paused';
    update dag set is_paused = true where dag_id = 'sc3_paused';
  " >/dev/null
}

prepare() {
  sh scripts/db-reset.sh >/dev/null
  # No worker: queued instances must stay queued, and nothing runs behind the setup.
  $COMPOSE stop airflow-worker airflow-triggerer >/dev/null
  wait_parsed
  psql_q "update dag set is_paused = true where dag_id not like 'sc3\_%';
          update dag set is_paused = false where dag_id like 'sc3\_%'" >/dev/null
  seed_pools
  local n=1
  while IFS='|' read -r dag run; do
    trigger "$dag" "$run" "2026-12-$(printf '%02d' "$n")T00:00:00Z"
    n=$((n + 1))
  done <<< "$RUNS"
  # The reference scheduler creates the instances and starts the runs; the observation window
  # starts from the designed states, so this pass is only preparation.
  $COMPOSE start airflow-scheduler >/dev/null
  wait_instances
  $COMPOSE stop airflow-scheduler >/dev/null
  set_states
  redis_cli FLUSHDB >/dev/null
}

# Proof that the scheduler of this side is the one that worked: a running job row with a
# heartbeat after the start, and at least one instance queued by it. Without this the stability
# window below can pass on the prepared state before the first pass.
wait_worked() {
  local mode="$1" mark="$2" jobs=0 queued=0
  for _ in $(seq 1 90); do
    jobs=$(psql_q "select count(*) from job where job_type = 'SchedulerJob' and state = 'running' and latest_heartbeat > '$mark'")
    queued=$(psql_q "select count(*) from task_instance where dag_id like 'sc3\_%' and state = 'queued'")
    [ "$jobs" -ge 1 ] && [ "$queued" -ge 1 ] && return 0
    sleep 2
  done
  echo "the $mode scheduler did not queue anything within the limit (new jobs=$jobs, queued=$queued)" >&2
  if [ "$mode" = "rust" ]; then
    tail -40 "$WORK/scheduler-$mode.log" >&2 || true
  else
    $COMPOSE logs --no-color --tail 40 airflow-scheduler >&2 || true
  fi
  return 1
}

fingerprint() {
  psql_q "select coalesce(string_agg(id::text || ':' || coalesce(state, ''), ',' order by id), '')
            from task_instance where dag_id like 'sc3\_%' and run_id <> 'filler'"
}

wait_stable() {
  local last="" current="" stable=0
  for _ in $(seq 1 90); do
    current=$(fingerprint)
    if [ "$current" = "$last" ]; then
      stable=$((stable + 2))
      [ "$stable" -ge 8 ] && return 0
    else
      stable=0
      last="$current"
    fi
    sleep 2
  done
  echo "the corpus did not settle" >&2
  return 1
}

dump() {
  psql_q "select dag_id || '|' || run_id || '|' || task_id || '|' || region_index || '|'
                 || coalesce(state, 'null')
            from task_instance
           where dag_id like 'sc3\_%' and run_id <> 'filler'
           order by dag_id, run_id, task_id, region_index" > "$1"
}

run_side() { # reference | rust
  local mode="$1"
  prepare
  local mark
  mark=$(psql_q "select now()")
  if [ "$mode" = "rust" ]; then
    kill_own "target/debug/airflow-scheduler"
    # No subshell: `$!` is the scheduler's own pid for the cleanup.
    sh scripts/run-rust-scheduler.sh > "$WORK/scheduler-$mode.log" 2>&1 &
    RUST_PIDS+=("$!")
  else
    $COMPOSE start airflow-scheduler >/dev/null
  fi
  wait_worked "$mode" "$mark"
  wait_stable
  dump "$WORK/side-$mode"
  $COMPOSE stop airflow-scheduler >/dev/null 2>&1 || true
  kill_own "target/debug/airflow-scheduler"
  redis_cli FLUSHDB >/dev/null || true
}

run_side reference
run_side rust

if ! diff -u "$WORK/side-reference" "$WORK/side-rust"; then
  echo "the queued instances differ from the 3.4.1 scheduler" >&2
  exit 1
fi
# The comparison must not be empty, and the designed outcome must be the real one.
[ "$(wc -l < "$WORK/side-reference" | tr -d ' ')" -ge 30 ] || { echo "the comparison is empty" >&2; exit 1; }
for line in \
  'sc3_starve|run_1|t17|-1|queued' \
  'sc3_slots|run_1|one|-1|queued' \
  'sc3_slots|run_1|two|-1|scheduled' \
  'sc3_over|run_1|over|-1|scheduled' \
  'sc3_deferred|run_1|plain|-1|queued' \
  'sc3_deferred|run_1|deferred|-1|scheduled' \
  'sc3_dagrun|run_b|only|-1|queued' \
  'sc3_task_dag|run_b|limited|-1|scheduled' \
  'sc3_task_run|run_1|limited|1|scheduled' \
  'sc3_paused|run_1|parked|-1|scheduled' \
  'sc3_loop|run_1|blocked|1|scheduled' \
  'sc3_loop_other|run_1|o1|-1|queued' \
  'sc3_starve|run_1|t01|-1|scheduled' \
  'sc3_dagrun|run_a|only|-1|running' \
  'sc3_task_dag|run_a|limited|-1|running' \
  'sc3_task_run|run_1|limited|0|running' \
  'sc3_loop|run_1|blocked|0|running' \
  'sc3_loop_other|run_1|o4|-1|queued'; do
  grep -qx "$line" "$WORK/side-reference" || { echo "missing expected line: $line" >&2; exit 1; }
done
echo "SC3 TASK LIMITS MATCH ($(wc -l < "$WORK/side-reference" | tr -d ' ') instances)"
