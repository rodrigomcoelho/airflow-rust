#!/usr/bin/env bash
# `POST /dags/{dag}/clearPartitions`: the native field reset for `run_id`/`partition_key` (dry-run
# and real), the counts, the skipped already-cleared runs, the proxy shapes and the audit rows.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
BASE="http://localhost:8080"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/clear-partitions-front.log 2>&1 &)
  for _ in $(seq 1 90); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 2
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
  BASE="http://localhost:18080"
fi
cleanup() { kill_own target/debug/run-original-stack; }
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
REST="$(cat .dev-token)"
create() {
  curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$1\",\"logical_date\":\"$2\"}" \
    'http://localhost:8080/api/v2/dags/canary/dagRuns'
}
create cp_1 2026-11-19T00:00:00Z
create cp_2 2026-11-20T00:00:00Z
create cp_3 2026-11-21T00:00:00Z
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
  call both-selectors canary '{"run_id":"cp_3","partition_key":"p1","dry_run":false}'
  call no-selector canary '{"dry_run":false}'
  call unknown-key canary '{"run_id":"cp_3","nope":true}'
  call missing-dag nope '{"run_id":"cp_1","dry_run":false}'
  printf '### runs\n'
  psql_q "select run_id || '|' || coalesce(partition_key, '-') || '|' || coalesce(partition_date::text, '-')
            from dag_run where dag_id = 'canary' and run_id like 'cp_%' order by run_id"
  printf '### audit\n'
  psql_q "select coalesce(dag_id, '-') || '|' || extra from log
           where event = 'clear_dag_run_partitions' order by id"
} > /tmp/clear-partitions-out.txt
cat /tmp/clear-partitions-out.txt
