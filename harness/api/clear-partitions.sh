#!/usr/bin/env bash
# `POST /dags/{dag}/clearPartitions`: the native field reset for `run_id`/`partition_key`/date window
# (dry-run and real), clear_task_instances on matched and already-cleared runs, the counts, the
# 400/404/422s, the skipped already-cleared runs and the audit rows.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
BASE="http://localhost:8080"
FALLBACK_LOG="/tmp/clear-partitions-fallback.log"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/clear-partitions-front.log 2>&1 &)
  for _ in $(seq 1 90); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 2
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
  BASE="http://localhost:18080"
fi
cleanup() {
  kill_own target/debug/run-original-stack
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
$COMPOSE stop airflow-scheduler >/dev/null
REST="$(cat .dev-token)"
create() {
  curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$1\",\"logical_date\":\"$2\"}" \
    'http://localhost:8080/api/v2/dags/canary/dagRuns'
}
create cp_1 2026-11-19T00:00:00Z
create cp_2 2026-11-20T00:00:00Z
create cp_3 2026-11-21T00:00:00Z
psql_q "update dag_run set state='success', start_date='2026-11-19T00:00:00Z', end_date='2026-11-19T00:00:03Z'
         where run_id like 'cp\_%'" >/dev/null
psql_q "update task_instance set state='success', try_number=1, start_date='2026-11-19T00:00:01Z',
               end_date='2026-11-19T00:00:02Z', duration=1.0, queued_dttm='2026-11-19T00:00:00.5Z',
               scheduled_dttm='2026-11-19T00:00:00.4Z', pid=123, hostname='worker-host',
               unixname='default'
         where run_id like 'cp\_%' and working_set" >/dev/null
psql_q "update dag_run set partition_key='p1', partition_date='2026-11-19T00:00:00Z' where run_id='cp_1'" >/dev/null
psql_q "update dag_run set partition_key='p1', partition_date='2026-11-20T00:00:00Z' where run_id='cp_2'" >/dev/null
psql_q "update dag_run set partition_key='p3', partition_date='2026-11-21T00:00:00Z' where run_id='cp_3'" >/dev/null

call() {
  local label="$1" dag="$2" body="$3"
  printf '### %s\n' "$label"
  curl -sS -o /tmp/clear-partitions-body.json -w 'status=%{http_code}\n' -X POST \
    -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' -d "$body" \
    "$BASE/api/v2/dags/$dag/clearPartitions"
  sed -E 's/[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z/<t>/g' /tmp/clear-partitions-body.json
  echo
}

{
  call dry-run canary '{"run_id":"cp_1"}'
  call real canary '{"run_id":"cp_1","dry_run":false}'
  call key-dry canary '{"partition_key":"p1"}'
  call key-real canary '{"partition_key":"p1","dry_run":false}'
  call key-again canary '{"partition_key":"p1","dry_run":false}'
  call missing-run canary '{"run_id":"nope","dry_run":false}'
  call date-window-dry canary '{"partition_date_start":"2026-11-21T00:00:00Z","partition_date_end":"2026-11-21T00:00:00Z"}'
  call date-window-tis-dry canary '{"partition_date_start":"2026-11-21T00:00:00Z","partition_date_end":"2026-11-21T00:00:00Z","clear_task_instances":true}'
  call clear-tis canary '{"run_id":"cp_3","dry_run":false,"clear_task_instances":true}'
  call date-window-hit canary '{"partition_date_start":"2026-11-21T00:00:00Z","partition_date_end":"2026-11-21T00:00:00Z","dry_run":false}'
  call date-window canary '{"partition_date_start":"2026-11-19T00:00:00Z","partition_date_end":"2026-11-20T00:00:00Z","dry_run":false}'
  call clear-tis-already-dry canary '{"run_id":"cp_3","clear_task_instances":true}'
  call clear-tis-already-real canary '{"run_id":"cp_3","dry_run":false,"clear_task_instances":true}'
  call date-naive-dry canary '{"partition_date_start":"2026-11-21T00:00:00","partition_date_end":"2026-11-21T00:00:00"}'
  call both-selectors canary '{"run_id":"cp_3","partition_key":"p1","dry_run":false}'
  call no-selector canary '{"dry_run":false}'
  call empty canary '{}'
  call unknown-key canary '{"run_id":"cp_3","nope":true}'
  call bad-date canary '{"run_id":"cp_3","partition_date_start":"bad","dry_run":false}'
  call date-order canary '{"partition_date_start":"2026-11-21T00:00:00Z","partition_date_end":"2026-11-20T00:00:00Z","dry_run":false}'
  call bad-bool canary '{"run_id":"cp_3","clear_task_instances":null,"dry_run":false}'
  call bad-string canary '{"partition_key":5,"dry_run":false}'
  call missing-dag nope '{"run_id":"cp_1","dry_run":false}'
  printf '### runs\n'
  psql_q "select run_id || '|' || coalesce(state, '-') || '|' || clear_number || '|' ||
                 coalesce(partition_key, '-') || '|' ||
                 coalesce(partition_date::text, '-') || '|' ||
                 case when start_date is null then '-' else 'start' end || '|' ||
                 case when end_date is null then '-' else 'end' end
            from dag_run where dag_id = 'canary' and run_id like 'cp\_%' order by run_id"
  printf '### tis\n'
  psql_q "select run_id || '|' || task_id || '|' || region_index || '|' || try_number || '|' ||
                 coalesce(state, '-') || '|' || coalesce(working_set::text, '-') || '|' ||
                 coalesce(archived_reason, '-') || '|' || max_tries || '|' || pool || '|' ||
                 coalesce(pool_slots::text, '-') || '|' || queue || '|' || coalesce(priority_weight::text, '-') || '|' ||
                 coalesce(executor, '-') || '|' ||
                 case when executor_config = decode('80057d942e', 'hex') then 'empty'
                      when executor_config is null then 'null'
                      else encode(executor_config, 'hex') end || '|' ||
                 coalesce(dag_version_id::text, '-')
            from task_instance where dag_id = 'canary' and run_id like 'cp\_%'
           order by run_id, task_id, region_index, try_number" |
    sed -E 's/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/<uuid>/g'
  printf '### audit\n'
  psql_q "select coalesce(dag_id, '-') || '|' || extra from log
           where event = 'clear_dag_run_partitions' order by id"
} > /tmp/clear-partitions-out.txt
if [ "$MODE" = "--rust" ] && [ -s "$FALLBACK_LOG" ]; then
  echo "clear-partitions fell back to the original:" >&2
  cat "$FALLBACK_LOG" >&2
  exit 1
fi
cat /tmp/clear-partitions-out.txt
