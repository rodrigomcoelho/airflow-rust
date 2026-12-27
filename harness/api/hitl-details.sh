#!/usr/bin/env bash
# HITL detail reads: the run collection (filters, ordering, pagination and its 400/422s), one
# detail, the try history, the two 404s and the `~` wildcard.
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
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/hitl-details-front.log 2>&1 &)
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
psql_q "update dag set is_paused = false where dag_id = 'canary'" >/dev/null
REST="$(cat .dev-token)"
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"hitl_1","logical_date":"2026-11-19T00:00:00Z"}' \
  "$BASE/api/v2/dags/canary/dagRuns"
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from task_instance where run_id='hitl_1' and task_id in ('bash','consume') and state='success'")" = "2" ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from task_instance where run_id='hitl_1' and task_id in ('bash','consume') and state='success'")" = "2" ] || {
  echo "the canary tasks did not finish" >&2; exit 1; }

# Frozen fields: the two task instances and the Dag version are pinned so the body only depends on
# the HITL rows; ids stay random and are normalized below.
psql_q "update task_instance set start_date='2026-11-19T00:00:01Z', end_date='2026-11-19T00:00:02Z', duration=1.0,
               queued_dttm='2026-11-19T00:00:00.5Z', scheduled_dttm='2026-11-19T00:00:00.4Z',
               pid=123, hostname='worker-host', unixname='default'
         where dag_id='canary' and run_id='hitl_1' and task_id in ('bash','consume')"
psql_q "update dag_run set logical_date='2026-11-19T00:00:00Z', run_after='2026-11-19T00:00:00.000001Z'
         where dag_id='canary' and run_id='hitl_1'"
psql_q "update dag_version set created_at='2026-11-19T00:00:00Z' where dag_id='canary'"

psql_q "insert into hitl_detail (ti_id, options, subject, body, defaults, multiple, params, assignees,
                                created_at, responded_at, responded_by, chosen_options, params_input)
        select ti.id, '[\"Approve\",\"Reject\"]'::json, 'Release approval', E'Please review\nthe build',
               '[\"Approve\"]'::json, false,
               '{\"ticket\":\"TEST-1\",\"note\":{\"value\":\"x\",\"description\":\"why\",\"schema\":{}}}'::json,
               '[{\"id\":\"1\",\"name\":\"Test User\"}]'::json, '2026-11-19T00:00:03.123456Z',
               null, null, null, '{}'::json
          from task_instance ti
         where ti.dag_id='canary' and ti.run_id='hitl_1' and ti.task_id='bash'"
psql_q "insert into hitl_detail (ti_id, options, subject, body, defaults, multiple, params, assignees,
                                created_at, responded_at, responded_by, chosen_options, params_input)
        select ti.id, '[\"A\",\"B\"]'::json, 'Pick one', null, null, true, '{}'::json, null,
               '2026-11-19T00:00:04Z', '2026-11-19T00:00:05Z',
               '{\"id\":\"1\",\"name\":\"Test User\"}'::json, '[\"B\"]'::json, '{\"answer\":\"B\"}'::json
          from task_instance ti
         where ti.dag_id='canary' and ti.run_id='hitl_1' and ti.task_id='consume'"

hit() {
  printf '### %s\n' "$1"
  curl -sS -o /tmp/hitl-details-body.json -w 'status=%{http_code}\n' \
    -H "Authorization: Bearer $REST" "$BASE$1"
  sed -E 's/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/<uuid>/g' \
    /tmp/hitl-details-body.json
  echo
}

{
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?order_by=subject'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?response_received=false&order_by=ti_id'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?response_received=true&order_by=-created_at'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?task_id_prefix_pattern=bash|consume&order_by=ti_id'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?subject_search=RELEASE&order_by=ti_id'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?subject_search=~&order_by=ti_id'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?task_id_pattern=ash&order_by=ti_id'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?state=success&map_index=-1&order_by=created_at&limit=1&offset=1'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?created_at_gte=2026-11-19T00:00:04Z&order_by=ti_id'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?responded_by_user_name=Test+User'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?region_id=00000000-0000-0000-0000-000000000000&region_index=-1&order_by=ti_id'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?task_id=&order_by=subject'
  hit "/api/v2/dags/~/dagRuns/~/hitlDetails?order_by=-created_at&response_received=false"
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?order_by=nope'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?limit=-1'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?map_index=x'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?response_received=maybe'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?state=bogus'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?created_at_gte=nope'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?region_id=nope'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?region_index=0'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/taskInstances/bash/-1/hitlDetails'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/taskInstances/consume/-1/hitlDetails'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/taskInstances/produce/-1/hitlDetails'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/taskInstances/nope/-1/hitlDetails'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/taskInstances/bash/0/hitlDetails'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/taskInstances/bash/x/hitlDetails'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/taskInstances/bash/-1/hitlDetails/tries/1'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/taskInstances/bash/-1/hitlDetails?region_id=00000000-0000-0000-0000-000000000000&region_index=-1'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/taskInstances/bash/-1/hitlDetails?region_id=00000000-0000-0000-0000-000000000000'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/taskInstances/bash/-1/hitlDetails?region_id=11111111-1111-4111-8111-111111111111&region_index=-1'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/taskInstances/bash/2/hitlDetails?region_id=00000000-0000-0000-0000-000000000000&region_index=3'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/taskInstances/bash/-1/hitlDetails?region_index=-1'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/taskInstances/bash/-1/hitlDetails?region_id=nope'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/taskInstances/bash/-1/hitlDetails?region_id=00000000-0000-0000-0000-000000000000&region_index=x'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/taskInstances/bash/-1/hitlDetails/tries/1?region_id=00000000-0000-0000-0000-000000000000&region_index=-1'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/taskInstances/bash/-1/hitlDetails/tries/1?region_index=-1'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?region_id=00000000-0000-0000-0000-000000000000&region_index=-2'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/taskInstances/consume/-1/hitlDetails/tries/1'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/taskInstances/consume/-1/hitlDetails/tries/2'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/taskInstances/bash/-1/hitlDetails/tries/x'

  # An archived attempt is hidden from the collection and the plain detail, visible in the history.
  psql_q "update task_instance set working_set=false where dag_id='canary' and run_id='hitl_1' and task_id='consume'" >/dev/null
  hit '/api/v2/dags/canary/dagRuns/hitl_1/hitlDetails?order_by=ti_id'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/taskInstances/consume/-1/hitlDetails'
  hit '/api/v2/dags/canary/dagRuns/hitl_1/taskInstances/consume/-1/hitlDetails/tries/1'
  psql_q "update task_instance set working_set=true where dag_id='canary' and run_id='hitl_1' and task_id='consume'" >/dev/null
} > /tmp/hitl-details-out.txt
cat /tmp/hitl-details-out.txt
assert_native
