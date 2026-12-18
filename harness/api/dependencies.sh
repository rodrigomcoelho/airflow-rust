#!/usr/bin/env bash
# `GET .../taskInstances/{task}/dependencies`: the scheduler-queued dependency set (state, run
# state, paused DAG, pool, start date), the tuple-shaped 404, and the shapes the unit proxies.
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
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/dependencies-front.log 2>&1 &)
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
  psql_q "update slot_pool set slots=128 where pool='default_pool';
          update dag set is_paused=false where dag_id='canary'" >/dev/null 2>&1 || true
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
REST="$(cat .dev-token)"
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"deps_1","logical_date":"2026-11-19T00:00:00Z"}' \
  "$BASE/api/v2/dags/canary/dagRuns"
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from task_instance where run_id='deps_1' and task_id='bash' and state='success'")" = "1" ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from task_instance where run_id='deps_1' and task_id='bash' and state='success'")" = "1" ] || {
  echo "the canary task did not finish" >&2; exit 1; }
# The scheduler must not schedule the TI whose dependencies are being read.
$COMPOSE stop airflow-scheduler >/dev/null
psql_q "update dag_run set state='running' where dag_id='canary' and run_id='deps_1'" >/dev/null

TI='/api/v2/dags/canary/dagRuns/deps_1/taskInstances/bash'
state() { psql_q "update task_instance set state=$1 where dag_id='canary' and run_id='deps_1' and task_id='bash'" >/dev/null; }
hit() {
  printf '### %s\n' "$1"
  curl -sS -o /tmp/dependencies-body.json -w 'status=%{http_code}\n' \
    -H "Authorization: Bearer $REST" "$BASE$1"
  sed -E 's/the current date is [0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+[+-][0-9]{2}:[0-9]{2}/the current date is <now>/g' \
    /tmp/dependencies-body.json
  echo
}

{
  hit "$TI/dependencies"
  state "'scheduled'"
  hit "$TI/dependencies"
  state 'NULL'
  hit "$TI/dependencies"
  state "'scheduled'"

  psql_q "update dag_run set state='success' where dag_id='canary' and run_id='deps_1'" >/dev/null
  hit "$TI/dependencies"
  psql_q "update dag_run set state='running' where dag_id='canary' and run_id='deps_1'" >/dev/null

  psql_q "update dag set is_paused=true where dag_id='canary'" >/dev/null
  hit "$TI/dependencies"
  psql_q "update dag set is_paused=false where dag_id='canary'" >/dev/null

  psql_q "update task_instance set pool='nope' where dag_id='canary' and run_id='deps_1' and task_id='bash'" >/dev/null
  hit "$TI/dependencies"
  psql_q "update task_instance set pool='default_pool' where dag_id='canary' and run_id='deps_1' and task_id='bash'" >/dev/null

  psql_q "update slot_pool set slots=0 where pool='default_pool'" >/dev/null
  hit "$TI/dependencies"
  psql_q "update slot_pool set slots=128 where pool='default_pool'" >/dev/null

  psql_q "update dag_run set logical_date='2025-06-01T00:00:00Z' where dag_id='canary' and run_id='deps_1'" >/dev/null
  hit "$TI/dependencies"
  # 2027 is in the future: the reference prints its own clock, so this call proxies.
  psql_q "update dag_run set logical_date='2027-06-01T00:00:00Z' where dag_id='canary' and run_id='deps_1'" >/dev/null
  hit "$TI/dependencies"
  psql_q "update dag_run set logical_date='2026-11-19T00:00:00Z' where dag_id='canary' and run_id='deps_1'" >/dev/null

  hit '/api/v2/dags/canary/dagRuns/deps_1/taskInstances/nope/dependencies'
  hit '/api/v2/dags/canary/dagRuns/deps_1/taskInstances/bash/0/dependencies'
  hit '/api/v2/dags/canary/dagRuns/deps_1/taskInstances/bash/dependencies?region_index=0'
  hit '/api/v2/dags/canary/dagRuns/deps_1/taskInstances/bash/dependencies?map_index=0'
  state "'success'"
} > /tmp/dependencies-out.txt
cat /tmp/dependencies-out.txt
