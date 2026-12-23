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

BASE="http://localhost:8080"
TOKEN="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(mktemp -d)"
PASSES="${PASSES:-6}"
CORPUS_DAGS=11
RUST_PIDS=()

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
asset_id() { psql_q "select id from asset where name = '$1' and uri = '$1'"; }
post_event() {
  curl -sS -f -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" \
    -H 'Content-Type: application/json' -d "{\"asset_id\":$1,\"extra\":{}}" \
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
  pkill -f "target/debug/airflow-scheduler" 2>/dev/null || true
  rm -f dags/asset_runs.py
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

install_corpus() { cp harness/scheduler/fixtures/asset_runs.py dags/asset_runs.py; }
install_edited() {
  sed 's/make("sc4_stale", \[stale, stale_other\])/make("sc4_stale", None)/' \
    harness/scheduler/fixtures/asset_runs.py > dags/asset_runs.py
}

wait_parsed() {
  local seen=""
  for _ in $(seq 1 150); do
    seen=$(psql_q "select count(*) from dag where dag_id like 'sc4\_%'")
    [ "$seen" = "$CORPUS_DAGS" ] && return 0
    sleep 2
  done
  echo "the dag-processor parsed $seen of $CORPUS_DAGS SC4 corpus Dags" >&2
  return 1
}

# The scheduler creates runs only for the corpus; the seeded time-scheduled Dags would add noise.
pause_others() {
  psql_q "update dag set is_paused = true where dag_id not like 'sc4\_%'" >/dev/null
  psql_q "update dag set is_paused = false where dag_id like 'sc4\_%'" >/dev/null
}

# Fixed pending slots so the time-based runs of the corpus are deterministic: the gated Dag is
# due, the asset-or-time Dag is not.
fixed_slots() {
  psql_q "update dag set next_dagrun = '2026-01-02T00:00:00Z',
                 next_dagrun_data_interval_start = '2026-01-01T00:00:00Z',
                 next_dagrun_data_interval_end = '2026-01-02T00:00:00Z',
                 next_dagrun_create_after = '2026-01-02T00:00:00Z'
           where dag_id = 'sc4_gated'" >/dev/null
  psql_q "update dag set next_dagrun = '2027-06-01T00:00:00Z',
                 next_dagrun_data_interval_start = '2027-05-31T00:00:00Z',
                 next_dagrun_data_interval_end = '2027-06-01T00:00:00Z',
                 next_dagrun_create_after = '2027-06-01T00:00:00Z'
           where dag_id = 'sc4_or_time'" >/dev/null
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
             || '|' || case when exists (
                   select 1 from dagrun_asset_event dae join asset_event e on e.id = dae.event_id
                    where dae.dag_run_id = dr.id and e.timestamp = dr.run_after)
                 then 'event' else dr.run_after::text end
             || '|' || coalesce(dr.partition_key, 'null') || '|' || coalesce(dr.conf::text, 'null')
             || '|' || coalesce(dr.state, 'null')
        from (select id, dag_id, run_type, triggered_by, logical_date, data_interval_start,
                     data_interval_end, run_after, partition_key, conf, state,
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
    echo "== dag_warning"
    psql_q "select dag_id || '|' || warning_type || '|' || replace(message, E'\n', '\\n')
              from dag_warning where dag_id like 'sc4\_%' order by 1"
  } > "$out.txt"
}

run_side() {
  MODE="$1"
  install_corpus
  sh scripts/db-reset.sh >/dev/null
  # Only the one-shot schedulers below may act for this side.
  $COMPOSE stop airflow-scheduler airflow-worker >/dev/null 2>&1 || true
  wait_parsed
  pause_others
  fixed_slots
  psql_q "insert into asset_alias_asset (alias_id, asset_id)
          select al.id, a.id from asset_alias al, asset a
           where al.name = 'sc4-alias' and a.name = 's3://sc4/alias-asset'
          on conflict do nothing" >/dev/null

  post_phase_events
  # Paused after its event was queued: the pending row must wait for the unpause.
  psql_q "update dag set is_paused = true where dag_id = 'sc4_paused'" >/dev/null

  run_scheduler "$1-pass1" || return 1
  dump "$1-pass1"

  # Phase 2: free the limited Dag, unpause the consumer, and drop the asset from one Dag.
  psql_q "update dag_run set state = 'success' where dag_id = 'sc4_limit'" >/dev/null
  psql_q "update dag set is_paused = false where dag_id = 'sc4_paused'" >/dev/null
  install_edited
  local edited=false
  for _ in $(seq 1 150); do
    if [ "$(psql_q "select (asset_expression is null)::text from dag where dag_id = 'sc4_stale'")" = "true" ]; then
      edited=true
      break
    fi
    sleep 2
  done
  if [ "$edited" != true ]; then
    echo "sc4_stale was not reparsed without its asset" >&2
    return 1
  fi
  fixed_slots

  run_scheduler "$1-pass2" || return 1
  dump "$1-pass2"
}

run_side reference
# The next side starts from a clean database: drop what this side wrote.
$COMPOSE exec -T redis redis-cli -n 0 FLUSHDB >/dev/null 2>&1 || true
run_side rust

for phase in pass1 pass2; do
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
echo "SC4 ASSET RUNS MATCH ($runs normalized rows in pass 1)"
