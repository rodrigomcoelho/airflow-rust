#!/usr/bin/env bash
# Issue #14: native list filters. Seeds one failed and one upstream_failed task instance and a
# failed Dag run on the canary, a task-group fixture for `task_group_id`, and XCom rows for the
# `exclude_internal_keys` filter. A filter the native list does not implement must still be
# delegated to the reference, never dropped.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
BASE="http://localhost:8080"
FALLBACK_LOG=/tmp/list-filters-fallback.log
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/list-filters-front.log 2>&1 &)
  for _ in $(seq 1 60); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 1
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
  BASE="http://localhost:18080"
fi
cleanup() {
  kill_own target/debug/run-original-stack
  $COMPOSE start airflow-scheduler airflow-dag-processor >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
REST="$(cat .dev-token)"
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"list_filters_1","logical_date":"2026-11-19T00:00:00Z"}' \
  "$BASE/api/v2/dags/canary/dagRuns"
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"group_1","logical_date":"2026-11-19T00:00:00Z"}' \
  "$BASE/api/v2/dags/example_task_group/dagRuns"
state=""
for _ in $(seq 1 120); do
  state=$(psql_q "select coalesce(state, '-') from dag_run where dag_id='canary' and run_id='list_filters_1'")
  case "$state" in success|failed) break ;; esac
  sleep 2
done
[ "$state" = "success" ] || { echo "the canary run did not finish: $state" >&2; exit 1; }
for _ in $(seq 1 120); do
  [ "$(psql_q "select count(*) from task_instance
               where dag_id='example_task_group' and run_id='group_1' and working_set")" -ge 9 ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from task_instance
             where dag_id='example_task_group' and run_id='group_1' and working_set")" -ge 9 ] || {
  echo "the example_task_group run did not create its task instances" >&2; exit 1; }

# The scheduler would overwrite these states; the fixture only needs the rows the filters read.
$COMPOSE stop airflow-scheduler airflow-dag-processor >/dev/null
psql_q "update dag_run
           set state='failed', logical_date='2026-11-19T00:00:00Z', run_after='2026-11-19T00:00:00Z',
               start_date='2026-11-19T00:00:01Z', end_date='2026-11-19T00:00:02Z'
         where dag_id='canary' and run_id='list_filters_1'" >/dev/null
psql_q "update task_instance
           set state='failed', start_date='2026-11-19T00:00:03Z', end_date='2026-11-19T00:00:04Z',
               duration=1
         where dag_id='canary' and run_id='list_filters_1' and task_id='bash'" >/dev/null
psql_q "update task_instance
           set state='upstream_failed', start_date='2026-11-19T00:00:03Z',
               end_date='2026-11-19T00:00:04Z', duration=1
         where dag_id='canary' and run_id='list_filters_1' and task_id='produce'" >/dev/null
psql_q "update dag_run
           set state='failed', logical_date='2026-11-19T00:00:00Z', run_after='2026-11-19T00:00:00Z',
               start_date='2026-11-19T00:00:01Z', end_date='2026-11-19T00:00:02Z'
         where dag_id='example_task_group' and run_id='group_1'" >/dev/null
psql_q "update task_instance
           set state='failed', start_date='2026-11-19T00:00:03Z', end_date='2026-11-19T00:00:04Z',
               duration=1
         where dag_id='example_task_group' and run_id='group_1'" >/dev/null
psql_q "insert into xcom_v2 (id, task_instance_id, key, value, \"timestamp\", dag_result)
        select gen_random_uuid(), ti.id, v.key, v.value, '2026-11-19T00:00:03Z'::timestamptz, false
          from task_instance ti,
               (values ('_airflow_loop_decision_reason', 'true'::jsonb),
                       ('visible_key', '\"ok\"'::jsonb),
                       ('xairflowxloopx', '1'::jsonb)) as v(key, value)
         where ti.dag_id='example_task_group' and ti.run_id='group_1'
           and ti.task_id='section_2.task_1' and ti.working_set" >/dev/null

# `total_entries` plus a stable projection of the rows the issue compares.
show() {
  local path="$1"
  printf '### %s\n' "$path"
  local code
  code=$(curl -sS -o /tmp/list-filters-body.json -w '%{http_code}' \
    -H "Authorization: Bearer $REST" "$BASE$path")
  printf 'status=%s ' "$code"
  python3 - <<'PY'
import json
body = json.load(open("/tmp/list-filters-body.json"))
if "task_instances" in body:
    rows = body["task_instances"]
    key = lambda row: (row["task_id"], row.get("state") or "none", row["dag_run_id"])
elif "dag_runs" in body:
    rows = body["dag_runs"]
    key = lambda row: (row["dag_run_id"], row.get("state") or "none", row["dag_id"])
elif "dags" in body:
    rows = body["dags"]
    key = lambda row: (row["dag_id"],)
else:
    rows = []
    key = lambda row: ()
print("total=%s rows=%s" % (
    body.get("total_entries"),
    ",".join(":".join(part) for part in sorted(key(row) for row in rows)),
))
PY
}

raw() {
  local path="$1"
  printf '### %s\n' "$path"
  curl -sS -o /tmp/list-filters-raw.json -w 'status=%{http_code}\n' \
    -H "Authorization: Bearer $REST" "$BASE$path"
  cat /tmp/list-filters-raw.json
  echo
}

TI='/api/v2/dags/canary/dagRuns/list_filters_1/taskInstances'
GROUP='/api/v2/dags/example_task_group/dagRuns/group_1/taskInstances'
XCOM='/api/v2/dags/example_task_group/dagRuns/group_1/taskInstances/section_2.task_1/xcomEntries'
{
  show "$TI?state=failed"
  show "$TI?state=failed&run_after_gte=2026-11-27T00:00:00Z"
  show "$TI?state=failed&state=upstream_failed"
  show "$TI?state=none"
  show "$TI?pool=does_not_exist"
  show "$TI?duration_gte=100"
  show "$TI?task_id=does_not_exist"
  show "$TI?task_id=bash"
  show "$TI?map_index=-1"
  show "$TI?start_date_gte=2026-11-19T00:00:03Z"
  show "$TI?end_date_lte=2026-11-19T00:00:04Z"
  show "$TI?logical_date_lte=2026-11-19T00:00:00Z"
  show "$TI?task_display_name_pattern=bash"
  show '/api/v2/dags/~/dagRuns/~/taskInstances?state=upstream_failed'
  show '/api/v2/dags/canary/dagRuns?state=failed'
  show '/api/v2/dags/~/dagRuns?state=failed'
  show '/api/v2/dags/canary/dagRuns?run_type=manual'
  show '/api/v2/dags/canary/dagRuns?run_type=backfill'
  show '/api/v2/dagStats?dag_ids=canary'
  show '/api/v2/dagStats?dag_ids=does_not_exist'
  show '/api/v2/dagStats?dag_ids=canary&dag_ids=does_not_exist'
  show "$GROUP?task_group_id=section_1"
  show "$GROUP?task_group_id=section_2"
  show "$GROUP?task_group_id=section_2.inner_section_2"
  show "$GROUP?task_group_id=section_1&task_id=section_1.task_2"
  show "$GROUP?task_group_id=section_1&task_id=zzz"
  show "$GROUP?task_group_id=section_1&state=failed"
  show '/api/v2/dags/example_task_group/dagRuns/~/taskInstances?task_group_id=section_1'
  show "$GROUP?task_group_id=nothere&task_group_id=section_1"
  raw "$GROUP?task_group_id=nothere"
  raw "$GROUP?task_group_id="
  raw "$GROUP?task_group_id=section_1&limit=-1"
  raw '/api/v2/dags/nope/dagRuns/~/taskInstances?task_group_id=section_1'
  raw '/api/v2/dags/~/dagRuns/~/taskInstances?task_group_id=section_1'
  raw "$XCOM?exclude_internal_keys=true"
  raw "$XCOM?exclude_internal_keys=false"
  raw "$XCOM?map_index=-1"
  raw "$XCOM?map_index=0"
  raw "$XCOM?map_index=0&map_index=-1"
  raw "$XCOM?map_index=-2"
  raw "$XCOM?map_index=x"
  raw "$XCOM?map_index=-2&exclude_internal_keys=bogus"
  raw "$XCOM?exclude_internal_keys=bogus"
  raw "$XCOM?limit=-1&exclude_internal_keys=bogus"
  raw "$XCOM?exclude_internal_keys=on&exclude_internal_keys=off"
} > /tmp/list-filters-out.txt
psql_q "delete from dag_tag;
        insert into dag_tag (name, dag_id) values
          ('alpha', 'canary'), ('alpine', 'canary'), ('beta', 'canary'),
          ('alpha', 'example_task_group'), ('gamma', 'example_task_group')" >/dev/null
{
  raw '/api/v2/dagTags?limit=2'
  raw '/api/v2/dagTags?limit=2&offset=1'
  raw '/api/v2/dagTags?order_by=-name&limit=2'
  raw '/api/v2/dagTags?tag_name_pattern=alp'
  raw '/api/v2/dagTags?tag_name_pattern=ALP'
  raw '/api/v2/dagTags?tag_name_pattern=pha%7Cgam'
  raw '/api/v2/dagTags?tag_name_prefix_pattern=al'
  raw '/api/v2/dagTags?tag_name_prefix_pattern=Al'
  raw '/api/v2/dagTags?tag_name_prefix_pattern=al%7Cga'
  raw '/api/v2/dagTags?tag_name_pattern=~&limit=2'
  raw '/api/v2/dagTags?tag_name_prefix_pattern=~&limit=2'
  raw '/api/v2/dagTags?limit=-1'
  raw '/api/v2/dagTags?offset=x'
  raw '/api/v2/dagTags?order_by=id'
  raw '/api/v2/dagTags?order_by=name&order_by=-name&limit=2'
} >> /tmp/list-filters-out.txt
if [ "$MODE" = "--rust" ] && [ -f "$FALLBACK_LOG" ] &&
   grep -E 'task_group_id|exclude_internal_keys|map_index' "$FALLBACK_LOG" >/dev/null; then
  echo "task_group_id/exclude_internal_keys/map_index fell back to the original:" >&2
  grep -E 'task_group_id|exclude_internal_keys|map_index' "$FALLBACK_LOG" >&2
  exit 1
fi
cat /tmp/list-filters-out.txt
