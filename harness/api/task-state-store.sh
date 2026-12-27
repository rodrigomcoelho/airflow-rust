#!/usr/bin/env bash
# Task state store: list/get/put/patch/delete, expiry forms, the strict bodies, scope query
# validation and the 404s (an archived attempt cannot be written but its keys still list).
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/reference.sh
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
BASE="http://localhost:8080"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/task-state-store-front.log 2>&1 &)
  for _ in $(seq 1 60); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 1
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
  BASE="http://localhost:18080"
fi
cleanup() { kill_own target/debug/run-original-stack; }
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
psql_q "update dag set is_paused=false where dag_id='canary'" >/dev/null
REST="$(cat .dev-token)"
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"ss_1","logical_date":"2026-11-19T00:00:00Z"}' \
  "$BASE/api/v2/dags/canary/dagRuns"
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from task_instance where run_id='ss_1' and task_id in ('bash','consume') and state='success'")" = "2" ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from task_instance where run_id='ss_1' and task_id in ('bash','consume') and state='success'")" = "2" ] || {
  echo "the canary tasks did not finish" >&2; exit 1; }

STORE='/api/v2/dags/canary/dagRuns/ss_1/taskInstances/bash/state-store'
call() {
  local method="$1" path="$2" body="${3:-}"
  printf '### %s %s %s\n' "$method" "$path" "$body"
  if [ -n "$body" ]; then
    curl -sS -o /tmp/task-state-store-body.json -w 'status=%{http_code}\n' -X "$method" \
      -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' -d "$body" "$BASE$path"
  else
    curl -sS -o /tmp/task-state-store-body.json -w 'status=%{http_code}\n' -X "$method" \
      -H "Authorization: Bearer $REST" "$BASE$path"
  fi
  sed -E 's/[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z/<t>/g' /tmp/task-state-store-body.json
  echo
}

{
  call PUT "$STORE/k1" '{"value":{"z":1,"a":[true,null,"é"]},"expires_at":"2026-12-01T00:00:00Z"}'
  call GET "$STORE/k1"
  call GET "$STORE"
  call PATCH "$STORE/k1" '{"value":"two"}'
  call GET "$STORE/k1"
  call PUT "$STORE/k2" '{"value":1,"expires_at":null}'
  call PUT "$STORE/k3" '{"value":[]}'
  call GET "$STORE/k2"
  call GET "$STORE/k3"
  call PUT "$STORE/bad-null" '{"value":null}'
  call PUT "$STORE/bad-extra" '{"value":1,"nope":2}'
  call PUT "$STORE/bad-missing" '{}'
  call PUT "$STORE/bad-short" '{"value":1,"expires_at":"nope"}'
  call PUT "$STORE/bad-naive" '{"value":1,"expires_at":"2026-12-01"}'
  call PUT "$STORE/epoch" '{"value":1,"expires_at":123}'
  call GET "$STORE/epoch"
  call PUT "$STORE/a/b" '{"value":7}'
  call GET "$STORE/a/b"
  call GET "$STORE"
  call GET "$STORE?limit=2&offset=1"
  call GET "$STORE/missing"
  call PATCH "$STORE/missing" '{"value":1}'
  call PATCH "$STORE/k1" '{"value":1,"expires_at":null}'
  call DELETE "$STORE/k2"
  call GET "$STORE/k2"
  call DELETE "$STORE/k2"
  call PUT "$STORE/k9" '{"value":9}'
  call DELETE "$STORE?all_map_indices=TRUE"
  call GET "$STORE"

  MISSING='/api/v2/dags/canary/dagRuns/ss_1/taskInstances/nope/state-store'
  call GET "$MISSING"
  call GET "$MISSING/k"
  call PUT "$MISSING/k" '{"value":1}'
  call PATCH "$MISSING/k" '{"value":1}'
  call DELETE "$MISSING/k"
  call DELETE "$MISSING"
  call GET "$STORE?map_index=-2"
  call GET "$STORE?map_index=x"
  call GET "$STORE?region_index=0"
  call GET "$STORE?region_index=-2"
  call GET "$STORE?region_id=nope"
  call GET "$STORE?region_id=00000000-0000-0000-0000-000000000000&region_index=-1"
  call DELETE "$STORE?all_map_indices=maybe"

  # An archived attempt addresses no store for writes, but its keys still list.
  CONSUME='/api/v2/dags/canary/dagRuns/ss_1/taskInstances/consume/state-store'
  call PUT "$CONSUME/keep" '{"value":"kept"}'
  call GET "$CONSUME/keep"
  psql_q "update task_instance set working_set=false where dag_id='canary' and run_id='ss_1' and task_id='consume'" >/dev/null
  call GET "$CONSUME/keep"
  call PUT "$CONSUME/new" '{"value":1}'
  call DELETE "$CONSUME"
  psql_q "update task_instance set working_set=true where dag_id='canary' and run_id='ss_1' and task_id='consume'" >/dev/null

  # A DagRun absent at the store write while the attempt and key still exist: PUT and PATCH
  # answer the reference's missing-DagRun 404 instead of a store key error. The FKs are dropped
  # so the orphan attempt and existing key survive the run deletion.
  call PUT "$STORE/orphan" '{"value":"before","expires_at":null}'
  psql_q "alter table task_instance drop constraint task_instance_dag_run_fkey" >/dev/null
  psql_q "alter table task_state_store drop constraint task_state_store_dag_run_fkey" >/dev/null
  psql_q "delete from dag_run where dag_id='canary' and run_id='ss_1'" >/dev/null
  call PUT "$STORE/orphan2" '{"value":2}'
  call PATCH "$STORE/orphan" '{"value":3}'
} > /tmp/task-state-store-out.txt
cat /tmp/task-state-store-out.txt
assert_native
