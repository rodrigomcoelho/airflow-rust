#!/usr/bin/env bash
# `GET .../xcomEntries/{key}`: the raw value, the rendered value (proxied), 404s and map_index.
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
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/xcom-front.log 2>&1 &)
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
REST="$(cat .dev-token)"
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"xcom_1","logical_date":"2026-11-19T00:00:00Z"}' \
  "$BASE/api/v2/dags/canary/dagRuns"
for _ in $(seq 1 60); do
  [ "$(psql_q "select count(*) from task_instance where run_id='xcom_1' and task_id='produce'")" -ge 1 ] && break
  sleep 2
done
psql_q "update dag_run set logical_date='2026-11-19T00:00:00Z',
               run_after='2026-11-19T00:00:00.000001Z' where run_id='xcom_1'" >/dev/null
psql_q "insert into xcom_v2 (id, task_instance_id, key, value, \"timestamp\", dag_result)
        select gen_random_uuid(), id, 'plain', '42'::jsonb, '2026-11-19T00:00:01.5Z', false
          from task_instance where run_id='xcom_1' and task_id='produce' and working_set" >/dev/null
psql_q "insert into xcom_v2 (id, task_instance_id, key, value, \"timestamp\", dag_result)
        select gen_random_uuid(), id, 'serde',
               '{\"__classname__\": \"builtins.int\", \"__version__\": 1, \"__data__\": 7}'::jsonb,
               '2026-11-19T00:00:02Z', false
          from task_instance where run_id='xcom_1' and task_id='produce' and working_set" >/dev/null

hit() {
  printf '### %s\n' "$1"
  curl -sS -o /tmp/xcom-body.json -w 'status=%{http_code}\n' \
    -H "Authorization: Bearer $REST" "$BASE$1"
  sed -E 's/20[0-9]{2}-[0-9]{2}-[0-9]{2}T[^"]+/<t>/g' /tmp/xcom-body.json
  echo
}

{
  hit '/api/v2/dags/canary/dagRuns/xcom_1/taskInstances/produce/xcomEntries/plain'
  hit '/api/v2/dags/canary/dagRuns/xcom_1/taskInstances/produce/xcomEntries/plain?map_index=-1'
  hit '/api/v2/dags/canary/dagRuns/xcom_1/taskInstances/produce/xcomEntries/serde'
  hit '/api/v2/dags/canary/dagRuns/xcom_1/taskInstances/produce/xcomEntries/serde?deserialize=true'
  hit '/api/v2/dags/canary/dagRuns/xcom_1/taskInstances/produce/xcomEntries/nope'
  hit '/api/v2/dags/canary/dagRuns/xcom_1/taskInstances/produce/xcomEntries/plain?map_index=0'
} > /tmp/xcom-out.txt
cat /tmp/xcom-out.txt
