#!/usr/bin/env bash
# SC4 gate: asset-triggered and asset-gated runs under the 3.4.1 scheduler and the native one.
#
# The same corpus (harness/scheduler/fixtures/asset_runs.py) is parsed by the reference Dag
# processor, asset events are posted through the REST API (so this does not need the task-side
# asset event write), and a one-shot scheduler of each implementation runs the same scripted
# phases. dag_run, dagrun_asset_event, asset_dag_run_queue, asset_active and dag_warning are
# dumped with random ids and wall-clock event times normalized, then diffed.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

BASE="http://localhost:8080"
TOKEN="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(mktemp -d)"
PASSES="${PASSES:-6}"
CORPUS_DAGS=17
RUST_PIDS=()

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
asset_id() { psql_q "select id from asset where name = '$1' and uri = '$1'"; }
post_event() {
  curl -sS -f -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" \
    -H 'Content-Type: application/json' -d "{\"asset_id\":$1,\"extra\":{}}" \
    "$BASE/api/v2/assets/events"
}
# The same endpoint with a partition key: the API creates the partitioned Dags' APDR rows.
post_partition_event() {
  curl -sS -f -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" \
    -H 'Content-Type: application/json' \
    -d "{\"asset_id\":$1,\"extra\":{},\"partition_key\":\"$2\"}" \
    "$BASE/api/v2/assets/events"
}

cleanup() {
  local rc=$?
  if [ "$rc" -ne 0 ]; then
    rm -rf /tmp/sc4-diagnostics
    cp -R "$WORK" /tmp/sc4-diagnostics 2>/dev/null || true
    echo "diagnostics kept in /tmp/sc4-diagnostics" >&2
  fi
  for pid in ${RUST_PIDS[@]+"${RUST_PIDS[@]}"}; do kill "$pid" 2>/dev/null || true; done
  kill_own "target/debug/airflow-scheduler"
  rm -f dags/asset_runs.py
  $COMPOSE start airflow-scheduler airflow-worker airflow-dag-processor >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

install_corpus() { cp harness/scheduler/fixtures/asset_runs.py dags/asset_runs.py; }

wait_parsed() {
  local seen=""
  for _ in $(seq 1 150); do
    # The serialized Dags, not the `dag` rows: 3.4.1 commits those first, and stopping the
    # processor in between leaves a Dag that an asset event cannot load (HTTP 500).
    seen=$(psql_q "select count(distinct dag_id) from serialized_dag where dag_id like 'sc4\_%'")
    [ "$seen" = "$CORPUS_DAGS" ] && return 0
    sleep 2
  done
  echo "the dag-processor parsed $seen of $CORPUS_DAGS SC4 corpus Dags" >&2
  psql_q "select filename || ' :: ' || left(stacktrace, 400) from import_error" >&2 || true
  $COMPOSE logs --tail 40 airflow-dag-processor >&2 || true
  return 1
}

# The scheduler creates runs only for the corpus; the seeded time-scheduled Dags would add noise.
pause_others() {
  psql_q "update dag set is_paused = true where dag_id not like 'sc4\_%'" >/dev/null
  psql_q "update dag set is_paused = false where dag_id like 'sc4\_%'" >/dev/null
}

# Fixed pending slots so the time-based runs of the corpus are deterministic: the gated Dag and
# the two max_active_runs Dags are due, the asset-or-time Dag is not.
fixed_slots() {
  psql_q "update dag set next_dagrun = '2026-01-02T00:00:00Z',
                 next_dagrun_data_interval_start = '2026-01-01T00:00:00Z',
                 next_dagrun_data_interval_end = '2026-01-02T00:00:00Z',
                 next_dagrun_create_after = '2026-01-02T00:00:00Z'
           where dag_id in ('sc4_gated', 'sc4_time_limited', 'sc4_time_timeout')" >/dev/null
  psql_q "update dag set next_dagrun = '2027-06-01T00:00:00Z',
                 next_dagrun_data_interval_start = '2027-05-31T00:00:00Z',
                 next_dagrun_data_interval_end = '2027-06-01T00:00:00Z',
                 next_dagrun_create_after = '2027-06-01T00:00:00Z'
           where dag_id = 'sc4_or_time'" >/dev/null
  # A partition-aware time Dag: the scheduled run gets this partition key and date.
  psql_q "update dag set next_dagrun = '2026-01-02T00:00:00Z',
                 next_dagrun_data_interval_start = '2026-01-01T00:00:00Z',
                 next_dagrun_data_interval_end = '2026-01-02T00:00:00Z',
                 next_dagrun_create_after = '2026-01-02T00:00:00Z',
                 next_dagrun_partition_key = '2026-01-01T00:00:00',
                 next_dagrun_partition_date = '2026-01-01T00:00:00Z'
           where dag_id = 'sc4_partition_time'" >/dev/null
}

run_scheduler() {
  if [ "$MODE" = "reference" ]; then
    $COMPOSE run --rm -T --no-deps \
      -e AIRFLOW__SCHEDULER__PARSING_CLEANUP_INTERVAL=1 \
      airflow-scheduler scheduler -n "$PASSES" -s > "$WORK/$1.log" 2>&1
  else
    AIRFLOW__SCHEDULER__PARSING_CLEANUP_INTERVAL=1 \
      sh scripts/run-rust-scheduler.sh -n "$PASSES" > "$WORK/$1.log" 2>&1
  fi
}

post_phase_events() {
  post_event "$(asset_id 's3://sc4/one')"
  post_event "$(asset_id 's3://sc4/one')"
  post_event "$(asset_id 's3://sc4/a')"
  post_event "$(asset_id 's3://sc4/b')"
  post_event "$(asset_id 's3://sc4/c')"
  post_event "$(asset_id 's3://sc4/alias-asset')"
  post_event "$(asset_id 's3://sc4/gated')"
  post_event "$(asset_id 's3://sc4/limit')"
  post_event "$(asset_id 's3://sc4/limit')"
  post_event "$(asset_id 's3://sc4/paused')"
  post_event "$(asset_id 's3://sc4/stale')"
  post_partition_event "$(asset_id 's3://sc4/part')" '2024-03-13T10:42:15'
}

dump() {
  local out="$WORK/$1"
  {
    echo "== dag_run"
    psql_q "
      select dr.dag_id || '|' || rn || '|' || dr.run_type || '|' || coalesce(dr.triggered_by, '-')
             || '|' || coalesce(dr.logical_date::text, 'null')
             || '|' || coalesce(dr.data_interval_start::text, 'null')
             || '|' || coalesce(dr.data_interval_end::text, 'null')
             || '|' || case
                 when dr.partition_key is not null then 'partition'
                 when exists (
                   select 1 from dagrun_asset_event dae join asset_event e on e.id = dae.event_id
                    where dae.dag_run_id = dr.id and e.timestamp = dr.run_after)
                 then 'event' else dr.run_after::text end
             || '|' || coalesce(dr.partition_key, 'null')
             || '|' || coalesce(dr.partition_date::text, 'null')
             || '|' || coalesce(dr.conf::text, 'null')
             || '|' || case
                 when dr.run_type = 'asset_triggered'
                   then regexp_replace(dr.run_id, '^asset_triggered__.*_[A-Za-z0-9]{8}$',
                                       'asset_triggered__TIMESTAMP_RANDOM')
                 when dr.partition_key is not null
                   then left(dr.run_id, length(dr.run_id) - 8) || 'RANDOM'
                 else '-' end
             || '|' || coalesce(dr.state, 'null')
        from (select id, dag_id, run_id, run_type, triggered_by, logical_date,
                     data_interval_start, data_interval_end, run_after, partition_key,
                     partition_date, conf, state,
                     row_number() over (partition by dag_id order by id) as rn
                from dag_run where dag_id like 'sc4\_%') dr
       order by dr.dag_id, rn"
    echo "== dagrun_asset_event"
    psql_q "
      select dr.dag_id || '|' || rn || '|' || a.name || '|' || a.uri
        from (select id, dag_id, row_number() over (partition by dag_id order by id) as rn
                from dag_run where dag_id like 'sc4\_%') dr
        join dagrun_asset_event dae on dae.dag_run_id = dr.id
        join asset_event e on e.id = dae.event_id
        join asset a on a.id = e.asset_id
       order by dr.dag_id, rn, a.name"
    echo "== asset_dag_run_queue"
    psql_q "select q.target_dag_id || '|' || a.name || '|' || a.uri
              from asset_dag_run_queue q join asset a on a.id = q.asset_id
             order by 1"
    echo "== asset_active"
    psql_q "select name || '|' || uri from asset_active
             where name like 's3://sc4/%' or uri like 's3://sc4/%' order by 1"
    echo "== asset_partition_dag_run"
    psql_q "select p.target_dag_id || '|' || p.partition_key
                 || '|' || coalesce(p.partition_date::text, 'null')
                 || '|' || case when p.created_dag_run_id is null then 'pending' else 'created' end
                 || '|' || (select count(*) from partitioned_asset_key_log l
                             where l.asset_partition_dag_run_id = p.id)
              from asset_partition_dag_run p
             where p.target_dag_id like 'sc4\\_%'
             order by p.target_dag_id, p.partition_key, p.id"
    echo "== dag_warning"
    psql_q "select dag_id || '|' || warning_type || '|' || replace(message, E'\n', '\\n')
              from dag_warning where dag_id like 'sc4\_%' order by 1"
  } > "$out.txt"
}

# The worker runs on the host while its task child runs in a container: the host's own address is
# the one URL both can reach (host.docker.internal does not resolve on the host).
host_address() {
  local address=""
  if command -v ipconfig >/dev/null 2>&1; then
    address=$(ipconfig getifaddr "$(route -n get default 2>/dev/null | awk '/interface:/{print $2}')" 2>/dev/null || true)
  fi
  [ -n "$address" ] || address=$(hostname -I 2>/dev/null | awk '{print $1}')
  printf '%s' "$address"
}

# Native runtime end to end: the producer's task succeeds through the Rust worker and the
# Execution API (no row inserted by hand), which writes the asset event and queues the consumer;
# the consumer's asset-triggered run is created and finishes too.
run_end_to_end() {
  for binary in target/debug/airflow-worker target/debug/airflow-execution; do
    if [ ! -x "$binary" ]; then
      echo "$binary is not built (cargo build -p airflow-worker -p airflow-execution)" >&2
      return 1
    fi
  done
  # Settle the A/B runs so the native runtime only has the end-to-end work.
  psql_q "update dag_run set state = 'success' where state in ('queued', 'running')" >/dev/null
  psql_q "update task_instance set state = 'success'
           where state in ('scheduled', 'queued', 'running')" >/dev/null
  $COMPOSE exec -T redis redis-cli -n 0 FLUSHDB >/dev/null 2>&1 || true
  psql_q "update dag set is_paused = true where dag_id like 'sc4\_%'" >/dev/null
  psql_q "update dag set is_paused = false
           where dag_id in ('sc4_e2e_producer', 'sc4_e2e_consumer')" >/dev/null

  sh scripts/run-rust-execution.sh > "$WORK/e2e-execution.log" 2>&1 &
  RUST_PIDS+=("$!")
  for _ in $(seq 1 30); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18093/execution/health || true)
    [ "$code" = "200" ] && break
    sleep 1
  done
  sh scripts/run-rust-scheduler.sh > "$WORK/e2e-scheduler.log" 2>&1 &
  RUST_PIDS+=("$!")
  local address
  address=$(host_address)
  if [ -z "$address" ]; then
    echo "cannot determine the host address the worker and its task container share" >&2
    return 1
  fi
  # Same ambient configuration the other native scripts load from .env.
  (
    set -a
    . ./.env
    set +a
    RUST_WORKER_EXECUTION_URL="http://$address:18093/execution/" \
      exec target/debug/airflow-worker
  ) > "$WORK/e2e-worker.log" 2>&1 &
  RUST_PIDS+=("$!")
  sleep 3

  curl -sS -f -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" \
    -H 'Content-Type: application/json' \
    -d '{"logical_date":"2026-11-20T00:00:00Z"}' \
    "$BASE/api/v2/dags/sc4_e2e_producer/dagRuns"

  local producer="" consumer=""
  for _ in $(seq 1 240); do
    producer=$(psql_q "select coalesce(state, '') from dag_run where dag_id = 'sc4_e2e_producer' order by id desc limit 1")
    consumer=$(psql_q "select coalesce(state, '') from dag_run where dag_id = 'sc4_e2e_consumer' order by id desc limit 1")
    [ "$producer" = success ] && [ "$consumer" = success ] && break
    sleep 2
  done
  echo "e2e producer=${producer:-none} consumer=${consumer:-none}"
  if [ "$producer" != success ] || [ "$consumer" != success ]; then
    tail -20 "$WORK/e2e-scheduler.log" "$WORK/e2e-worker.log" "$WORK/e2e-execution.log" >&2 || true
    return 1
  fi
  local left
  left=$(psql_q "select count(*) from asset_dag_run_queue where target_dag_id = 'sc4_e2e_consumer'")
  [ "$left" = 0 ] || { echo "the consumer still has $left queued rows" >&2; return 1; }
  local consumed
  consumed=$(psql_q "select count(*) from dagrun_asset_event dae
                       join dag_run dr on dr.id = dae.dag_run_id
                      where dr.dag_id = 'sc4_e2e_consumer'")
  [ "$consumed" -ge 1 ] || { echo "the consumer run has no consumed events" >&2; return 1; }
}

run_side() {
  MODE="$1"
  install_corpus
  sh scripts/db-reset.sh >/dev/null
  # Only the one-shot schedulers below may act for this side.
  $COMPOSE stop airflow-scheduler airflow-worker >/dev/null 2>&1 || true
  wait_parsed
  pause_others
  # Nothing may rewrite the dag rows (slots, asset expression) once the phases script them.
  $COMPOSE stop airflow-dag-processor >/dev/null 2>&1 || true
  fixed_slots
  psql_q "insert into asset_alias_asset (alias_id, asset_id)
          select al.id, a.id from asset_alias al, asset a
           where al.name = 'sc4-alias' and a.name = 's3://sc4/alias-asset'
          on conflict do nothing" >/dev/null
  # The conflicting asset's active row is fixed in advance, so the winner is not decided by the
  # (unordered) activation query: the active one stays, the other Dag gets the warning. A name is
  # unique in asset_active, so the earlier undefined winner is removed first.
  psql_q "delete from asset_active where name = 's3://sc4/conflict'" >/dev/null
  psql_q "insert into asset_active (name, uri) values ('s3://sc4/conflict', 's3://sc4/conflict/1')" >/dev/null
  if [ "$(psql_q "select uri from asset_active where name = 's3://sc4/conflict'")" != "s3://sc4/conflict/1" ]; then
    echo "the conflicting asset is not pinned to s3://sc4/conflict/1" >&2
    return 1
  fi
  # The scheduler must write the warning for the losing Dag itself.
  psql_q "delete from dag_warning
           where warning_type = 'asset conflict'
             and dag_id in ('sc4_conflict_a', 'sc4_conflict_b')" >/dev/null

  post_phase_events
  # Paused after its event was queued: the pending row must wait for the unpause.
  psql_q "update dag set is_paused = true where dag_id = 'sc4_paused'" >/dev/null

  run_scheduler "$1-pass1" || return 1
  dump "$1-pass1"

  # Phase 2: finish the runs of the max_active_runs Dags through the scheduler itself (a task
  # success for one, a dagrun_timeout for the other) and move their pending slot forward. The
  # next run must be created in a later pass without any Dag parse in between.
  psql_q "update task_instance set state = 'success', end_date = now()
           where dag_id = 'sc4_time_limited'" >/dev/null
  psql_q "update dag_run set start_date = now() - interval '1 hour'
           where dag_id = 'sc4_time_timeout' and state = 'running'" >/dev/null
  psql_q "update dag set next_dagrun = '2026-02-01T00:00:00Z',
                 next_dagrun_data_interval_start = '2026-01-31T00:00:00Z',
                 next_dagrun_data_interval_end = '2026-02-01T00:00:00Z',
                 next_dagrun_create_after = '2026-02-01T00:00:00Z'
           where dag_id in ('sc4_time_limited', 'sc4_time_timeout')" >/dev/null
  # Unpause the consumer and free the asset-limited Dag.
  psql_q "update dag_run set state = 'success' where dag_id = 'sc4_limit'" >/dev/null
  psql_q "update dag set is_paused = false where dag_id = 'sc4_paused'" >/dev/null
  # A pending APDR still fires at max_active_runs/exceeds_max_non_backfill: the run is created
  # queued and waits at the QUEUED->RUNNING gate (SJR:2467-2470).
  psql_q "update dag set max_active_runs = 1, exceeds_max_non_backfill = true
           where dag_id = 'sc4_partitioned'" >/dev/null
  post_partition_event "$(asset_id 's3://sc4/part')" '2024-03-14T09:00:00'

  run_scheduler "$1-pass2" || return 1
  dump "$1-pass2"

  # Phase 3: a Dag that stops depending on an asset. The Dag processor's resulting rows (no
  # asset expression, no schedule references) are applied directly so the phase does not depend
  # on its refresh interval; the native and the reference schedulers then see the same state.
  psql_q "update dag set asset_expression = null where dag_id = 'sc4_stale'" >/dev/null
  psql_q "delete from dag_schedule_asset_reference where dag_id = 'sc4_stale'" >/dev/null
  # A legacy APDR with no rollup fingerprint is stale: it and its key log are dropped, no run.
  post_partition_event "$(asset_id 's3://sc4/part')" '2024-03-15T09:00:00'
  psql_q "update asset_partition_dag_run set rollup_fingerprint = null
           where created_dag_run_id is null" >/dev/null

  run_scheduler "$1-pass3" || return 1
  dump "$1-pass3"
}

# The shared stack mounts the dags folder of whichever checkout created it: recreate it from
# this checkout before parsing anything (we hold the stack lock).
$COMPOSE up -d --force-recreate >/dev/null 2>&1

run_side reference
# The next side starts from a clean database: drop what this side wrote.
$COMPOSE exec -T redis redis-cli -n 0 FLUSHDB >/dev/null 2>&1 || true
run_side rust

for phase in pass1 pass2 pass3; do
  if ! diff -u "$WORK/reference-$phase.txt" "$WORK/rust-$phase.txt"; then
    echo "SC4 $phase differs from the 3.4.1 scheduler" >&2
    exit 1
  fi
done

runs=$(grep -c '^sc4_' "$WORK/reference-pass1.txt" || true)
if [ "${runs:-0}" -lt 8 ]; then
  echo "the comparison is empty or short: only $runs corpus rows in pass 1" >&2
  exit 1
fi

# The partition cases must really be in the dumps: an empty new case would match trivially.
partition_rows=$(cat "$WORK"/reference-pass*.txt | grep -c '^sc4_partition' || true)
if [ "${partition_rows:-0}" -lt 3 ]; then
  echo "the partition cases are missing from the comparison: only $partition_rows rows" >&2
  exit 1
fi
echo "partition rows compared: $partition_rows"

# The native runtime end to end runs on the Rust side's database after the A/B matched.
run_end_to_end
echo "SC4 ASSET RUNS MATCH ($runs normalized rows in pass 1)"
