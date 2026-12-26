#!/usr/bin/env bash
# Row SC2: the mapped rows a Dag run is born with, A/B against 3.4.1.
#
# For every expansion shape (literal expand, literal cross product, dict and tuple expand, zero
# length at the root and under an upstream, expand over an XCom, expand_kwargs literal and over an
# XCom, mapped task group, nested mapped group, second-order mapping, a plain consumer of a mapped
# result, and tasks outside the run's date window) it dumps the `dynamic_region` and
# `task_instance` rows the run creation wrote, through the API and through a backfill. The
# scheduler is stopped: expansion after creation is the scheduler half (PR 2).
#
#   sh harness/api/mapped-creation.sh            # reference API
#   sh harness/api/mapped-creation.sh --rust     # native API
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null | tr -d '\r'; }
BASE="http://localhost:8080"
PROBE="mapped_creation_probe"
FALLBACK_LOG="/tmp/mapped-creation-fallback.log"

if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh \
    > /tmp/mapped-creation-front.log 2>&1 &)
  for _ in $(seq 1 150); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 2
  done
  [ "$code" = "200" ] || {
    echo "the front door did not become healthy" >&2
    tail -20 /tmp/mapped-creation-front.log >&2 || true
    exit 1
  }
  BASE="http://localhost:18080"
fi

cleanup() {
  kill_own target/debug/run-original-stack
  rm -f "dags/$PROBE.py"
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
rm -f "dags/$PROBE.py"
cp "harness/api/fixtures/$PROBE.py" "dags/$PROBE.py"
$COMPOSE restart airflow-dag-processor >/dev/null
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from dag where dag_id = '$PROBE'")" = "1" ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from dag where dag_id = '$PROBE'")" = "1" ] || {
  echo "$PROBE was not parsed" >&2
  psql_q "select filename || '|' || coalesce(stacktrace, '') from import_error" >&2 || true
  exit 1
}
# Creation must be the only writer: no scheduling pass, no worker.
$COMPOSE stop airflow-scheduler airflow-worker >/dev/null
psql_q "update dag set is_paused = false where dag_id = '$PROBE'" >/dev/null
REST="$(cat .dev-token)"

trigger() {
  local run="$1" logical="$2" status
  status=$(curl -sS -o /tmp/mapped-creation-trigger.json -w '%{http_code}' -X POST \
    -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$run\",\"logical_date\":\"$logical\"}" \
    "$BASE/api/v2/dags/$PROBE/dagRuns")
  [ "$status" = "200" ] || {
    echo "trigger $run failed with $status: $(cat /tmp/mapped-creation-trigger.json)" >&2
    exit 1
  }
}

dump() {
  local label="$1" filter="$2"
  printf '### %s\n' "$label"
  psql_q "
    with recursive rp as (
      select id, node_id, parent_region_id, parent_region_index, node_id::text as path
        from dynamic_region
       where dag_id = '$PROBE' and run_id $filter and parent_region_id is null
      union all
      select r.id, r.node_id, r.parent_region_id, r.parent_region_index,
             p.path || '>' || r.node_id || ':' || r.parent_region_index
        from dynamic_region r join rp p on r.parent_region_id = p.id
    )
    select 'region|' || r.node_id || '|' || coalesce(p.node_id, '-') || '|'
           || coalesce(r.parent_region_index::text, '-') || '|' || r.resumes_from_index
           || '|' || coalesce(encode(r.slot_key, 'hex'), 'null')
      from dynamic_region r left join dynamic_region p on p.id = r.parent_region_id
     where r.dag_id = '$PROBE' and r.run_id $filter
    union all
    select 'ti|' || ti.task_id || '|' || coalesce(rp.path, 'sentinel') || '|' || ti.region_index
           || '|' || coalesce(ti.state, 'null') || '|' || ti.try_number || '|' || ti.max_tries
           || '|' || ti.pool || '|' || coalesce(ti.queue, 'null') || '|'
           || coalesce(ti.priority_weight::text, 'null') || '|' || ti.operator || '|'
           || coalesce(ti.custom_operator_name, 'null') || '|' || coalesce(ti.is_stub::text, 'null')
           || '|' || coalesce(ti.task_display_name, 'null') || '|' || ti.working_set || '|'
           || (ti.dag_version_id is not null)
      from task_instance ti left join rp on rp.id = ti.region_id
     where ti.dag_id = '$PROBE' and ti.run_id $filter
    order by 1"
}

trigger mcp_api_1 2026-12-01T00:00:00Z
dump api "in ('mcp_api_1')"

status=$(curl -sS -o /tmp/mapped-creation-backfill.json -w '%{http_code}' -X POST \
  -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d "{\"dag_id\":\"$PROBE\",\"from_date\":\"2026-12-02T00:00:00Z\",\"to_date\":\"2026-12-03T00:00:00Z\"}" \
  "$BASE/api/v2/backfills")
[ "$status" = "200" ] || {
  echo "backfill failed with $status: $(cat /tmp/mapped-creation-backfill.json)" >&2
  exit 1
}
for _ in $(seq 1 30); do
  [ "$(psql_q "select count(*) from dag_run where dag_id = '$PROBE' and run_type = 'backfill'")" -ge 1 ] && break
  sleep 1
done
dump backfill "like 'backfill__%'"
