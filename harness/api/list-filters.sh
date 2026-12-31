#!/usr/bin/env bash
# Issue #14: native list filters. Seeds one failed and one upstream_failed task instance and a
# failed Dag run on the canary, a task-group fixture for `task_group_id`, and XCom rows for the
# `exclude_internal_keys` filter. A filter is never dropped.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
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
# The scheduler only starts queued runs of unpaused Dags (`get_queued_dag_runs_to_set_running`).
psql_q "update dag set is_paused=false where dag_id in ('canary', 'example_task_group')" >/dev/null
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
# `consume` keeps its real state; pin its duration so `duration_gt` does not depend on the runner.
psql_q "update task_instance set duration=0.1
         where dag_id='canary' and run_id='list_filters_1' and task_id='consume'" >/dev/null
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
elif "tags" in body:
    rows = body["tags"]
    key = lambda row: (row,)
elif "dag_warnings" in body:
    rows = body["dag_warnings"]
    key = lambda row: (row["dag_id"], row["warning_type"])
else:
    rows = []
    key = lambda row: ()
print("total=%s rows=%s" % (
    body.get("total_entries"),
    ",".join(":".join(part) for part in sorted(key(row) for row in rows)),
))
PY
}

ordered() {
  local path="$1"
  printf '### %s\n' "$path"
  local code
  code=$(curl -sS -o /tmp/list-filters-body.json -w '%{http_code}' \
    -H "Authorization: Bearer $REST" "$BASE$path")
  printf 'status=%s ' "$code"
  python3 - <<'PY'
import json
body = json.load(open("/tmp/list-filters-body.json"))
rows = body.get("dags", [])
print("total=%s rows=%s" % (
    body.get("total_entries"),
    ",".join(row["dag_id"] for row in rows),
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
{
  # Previously rejected keys on the Dag list family, all valid filters, special LIKE characters
  # and the pydantic 400/422 bodies.
  psql_q "update dag
             set owners='ops_lead%test\\team', dag_display_name='Canary\\100%_x'
           where dag_id='canary'" >/dev/null
  psql_q "update dag set owners='ops_leadXtestYteam' where dag_id='example_task_group'" >/dev/null
  psql_q "insert into dag_tag (name, dag_id) values
            ('pct%tag', 'canary'), ('under_score', 'canary'), ('back\\slash', 'canary')" >/dev/null
  psql_q "insert into dag_favorite (user_id, dag_id) values ('other_user', 'example_task_group')" >/dev/null
  curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" "$BASE/api/v2/dags/canary/favorite"
  ordered '/api/v2/dags?limit=3&offset=1'
  ordered '/api/v2/dags?order_by=dag_id&limit=3'
  ordered '/api/v2/dags?order_by=-dag_display_name&limit=3'
  ordered '/api/v2/dags?order_by=dag_display_name&limit=3'
  ordered '/api/v2/dags?order_by=next_dagrun&limit=3'
  ordered '/api/v2/dags?order_by=last_run_state&limit=5'
  ordered '/api/v2/dags?order_by=-last_run_start_date&limit=5'
  ordered '/api/v2/dags?order_by=last_run_state&order_by=dag_id&limit=5'
  ordered '/api/v2/dags?order_by=--dag_id&limit=3'
  show '/api/v2/dags?tags=canary'
  show '/api/v2/dags?tags=alpha&tags=beta&tags_match_mode=any'
  show '/api/v2/dags?tags=alpha&tags=beta&tags_match_mode=all'
  show '/api/v2/dags?owners=ops_lead%25test%5Cteam'
  show '/api/v2/dags?owners=ops_lead_'
  show '/api/v2/dags?owners=ops%25'
  show '/api/v2/dags?dag_id_pattern=can%25'
  show '/api/v2/dags?dag_id_pattern=can_ry'
  show '/api/v2/dags?dag_id_pattern=can%5C_ry'
  show '/api/v2/dags?dag_id_pattern=canary%7Cexample_task_group'
  show '/api/v2/dags?dag_id_pattern=~&limit=2'
  show '/api/v2/dags?dag_id_prefix_pattern=can'
  show '/api/v2/dags?dag_id_prefix_pattern=Can'
  show '/api/v2/dags?dag_id_prefix_pattern=can%7Cexample_task_group'
  show '/api/v2/dags?dag_id_prefix_pattern=~&limit=2'
  show '/api/v2/dags?dag_display_name_pattern=canary'
  show '/api/v2/dags?dag_display_name_pattern=Canary%5C%5C100%5C%25%5C_x'
  show '/api/v2/dags?dag_display_name_pattern=ops_lead'
  show '/api/v2/dags?dag_display_name_prefix_pattern=Canary'
  show '/api/v2/dags?dag_display_name_prefix_pattern=canary'
  show '/api/v2/dags?dag_display_name_prefix_pattern=bridge_bench'
  show '/api/v2/dags?exclude_stale=true&limit=5'
  show '/api/v2/dags?exclude_stale=false&limit=5'
  show '/api/v2/dags?paused=true&limit=5'
  show '/api/v2/dags?paused=false&limit=5'
  show '/api/v2/dags?has_import_errors=false&limit=5'
  show '/api/v2/dags?has_import_errors=true&limit=5'
  show '/api/v2/dags?last_dag_run_state=failed'
  show '/api/v2/dags?last_dag_run_state=success'
  show '/api/v2/dags?dag_run_state=failed'
  show '/api/v2/dags?dag_run_state=failed&dag_run_state=success'
  show '/api/v2/dags?dag_run_state=none'
  show '/api/v2/dags?dag_run_start_date_gte=2026-11-19T00:00:01Z'
  show '/api/v2/dags?dag_run_start_date_gt=2026-11-19T00:00:01Z'
  show '/api/v2/dags?dag_run_start_date_lte=2026-11-19T00:00:00Z'
  show '/api/v2/dags?dag_run_start_date_lt=2026-11-19T00:00:01Z'
  show '/api/v2/dags?dag_run_end_date_gte=2026-11-19T00:00:02Z'
  show '/api/v2/dags?dag_run_end_date_lte=2026-11-19T00:00:02Z'
  show '/api/v2/dags?dag_run_end_date_lt=2026-11-19T00:00:02Z'
  show '/api/v2/dags?bundle_name=dags-folder&limit=5'
  show '/api/v2/dags?bundle_name=does_not_exist'
  show '/api/v2/dags?bundle_version=nope'
  show '/api/v2/dags?bundle_name='
  show '/api/v2/dags?has_asset_schedule=true'
  show '/api/v2/dags?has_asset_schedule=false&limit=5'
  show '/api/v2/dags?asset_dependency=example'
  show '/api/v2/dags?asset_dependency=does_not_exist'
  show '/api/v2/dags?asset_dependency='
  show '/api/v2/dags?is_favorite=true'
  show '/api/v2/dags?is_favorite=false&limit=5'
  show '/api/v2/dags?timetable_type=NullTimetable'
  show '/api/v2/dags?timetable_type=CronTriggerTimetable'
  show '/api/v2/dags?timetable_type=NullTimetable&timetable_type=OnceTimetable'
  show '/api/v2/dags?is_scheduled=true&limit=5'
  show '/api/v2/dags?is_scheduled=false&limit=5'
  show '/api/v2/dags?unknown_key=ignored&limit=2'
  show '/api/v2/dags?limit=-1&limit=5&offset=%2B1&paused=maybe&paused=true'
  show '/api/v2/dags?tags_match_mode=nope&tags_match_mode=any&limit=2'
  raw '/api/v2/dags?paused=maybe'
  raw '/api/v2/dags?tags_match_mode=nope'
  raw '/api/v2/dags?last_dag_run_state=nope'
  raw '/api/v2/dags?dag_run_state=nope'
  raw '/api/v2/dags?order_by=nope'
  raw '/api/v2/dags?order_by=last_run_run_after'
  raw '/api/v2/dags?limit=-1&offset=x&paused=maybe&tags_match_mode=x&last_dag_run_state=x&is_scheduled=x&exclude_stale=x&has_import_errors=x'
  raw '/api/v2/dags?dag_run_start_date_gte=bad'
  raw '/api/v2/dags?dag_run_start_date_gte=2026-13-99'
  raw '/api/v2/dags?dag_run_start_date_gte=&dag_run_end_date_lte=also-bad&is_scheduled=x'
  raw '/api/v2/dags?limit=-1&order_by=nope'
  raw '/api/v2/dags?is_favorite=maybe&has_asset_schedule=maybe'
  raw '/api/v2/dags?tags=canary&tags_match_mode=nope'
  raw '/api/v2/dags?dag_run_state=nope&limit=-1'
  raw '/api/v2/dags?order_by=last_run_state&order_by=nope'
  show '/api/v2/dagTags?tag_name_pattern=pct%25'
  show '/api/v2/dagTags?tag_name_pattern=back%5C%5Cslash'
  show '/api/v2/dagTags?tag_name_prefix_pattern=pct%25'
  show '/api/v2/dagTags?tag_name_prefix_pattern=back%5Cslash'
  show '/api/v2/dagTags?tag_name_prefix_pattern=under_'
  show '/api/v2/dagTags?limit=-1&limit=2&offset=%2B1&order_by=-name'
  show '/api/v2/dagStats?limit=1'
  show '/api/v2/dagStats?unknown=1'
  show '/api/v2/dagStats?dag_ids='
  show '/api/v2/dags?tags=canary&tags=alpha&tags_match_mode=all'
  raw '/api/v2/dags?limit=-1&offset=-1'
  raw '/api/v2/dagTags?order_by=id&limit=-1'
  show '/api/v2/dagWarnings?dag_id=&unknown=1&limit=1'
} >> /tmp/list-filters-out.txt
psql_q "update dag_run
           set conf='{\"team\":\"ops\",\"Case\":\"Mixed\"}'::jsonb, bundle_version='v1',
               updated_at='2026-11-19T00:00:05Z', partition_key='2026-11-19'
         where dag_id='canary' and run_id='list_filters_1';
        update dag_run
           set conf='{\"team\":\"other\"}'::jsonb, bundle_version='v2',
               updated_at='2026-11-20T00:00:05Z', partition_key='p|ipe'
         where dag_id='example_task_group' and run_id='group_1';
        update task_instance
           set updated_at='2026-11-19T00:00:06Z', try_number=2,
               task_display_name='Custom Bash', custom_operator_name='CustomBash',
               rendered_map_index='label_x'
         where dag_id='canary' and run_id='list_filters_1' and task_id='bash';
        update task_instance
           set updated_at='2026-11-19T00:00:07Z', operator='PythonOperator'
         where dag_id='canary' and run_id='list_filters_1' and task_id='produce';
        insert into asset (id, name, uri, \"group\", extra, created_at, updated_at)
          values (990801, 'f8_asset_name', 's3://f8_asset_uri', 'f8_group', '{}'::json, now(), now())
          on conflict (id) do nothing;
        insert into asset_event (id, asset_id, extra, \"timestamp\", source_dag_id,
                                 source_task_id, source_run_id)
          values (990802, 990801, '{}'::json, now(), 'canary', 'bash', 'list_filters_1')
          on conflict (id) do nothing;
        insert into dagrun_asset_event (dag_run_id, event_id)
          select dr.id, 990802 from dag_run dr
           where dr.dag_id='canary' and dr.run_id='list_filters_1'
          on conflict do nothing" >/dev/null
run_order() {
  local path="$1"
  printf '### %s\n' "$path"
  local code
  code=$(curl -sS -o /tmp/list-filters-body.json -w '%{http_code}' \
    -H "Authorization: Bearer $REST" "$BASE$path")
  printf 'status=%s ' "$code"
  python3 - <<'PY'
import json
body = json.load(open("/tmp/list-filters-body.json"))
rows = body.get("dag_runs", [])
print("total=%s order=%s" % (
    body.get("total_entries"), ",".join(row["dag_run_id"] for row in rows)))
PY
}
{
  # Every 3.4.1 DagRun filter applied natively, plus pydantic validation and order/cursor.
  show '/api/v2/dags/canary/dagRuns?duration_gte=0.5&duration_lte=2'
  show '/api/v2/dags/canary/dagRuns?updated_at_gte=2026-11-19T00:00:00Z&updated_at_lte=2026-11-19T00:01:00Z'
  show '/api/v2/dags/canary/dagRuns?conf_contains=ops'
  show '/api/v2/dags/canary/dagRuns?conf_contains=OPS'
  show '/api/v2/dags/canary/dagRuns?conf_contains=Case'
  show '/api/v2/dags/canary/dagRuns?dag_version=1'
  show '/api/v2/dags/canary/dagRuns?dag_version=999'
  show '/api/v2/dags/canary/dagRuns?dag_version=1&dag_version=999'
  show '/api/v2/dags/canary/dagRuns?bundle_version=v1'
  show '/api/v2/dags/canary/dagRuns?bundle_version=v2&bundle_version='
  show '/api/v2/dags/canary/dagRuns?run_id_pattern=list_filters'
  show '/api/v2/dags/canary/dagRuns?run_id_pattern=list_filters%7Cgroup'
  show '/api/v2/dags/canary/dagRuns?run_id_pattern=~&limit=3'
  show '/api/v2/dags/canary/dagRuns?run_id_prefix_pattern=list_'
  show '/api/v2/dags/canary/dagRuns?run_id_prefix_pattern=List_'
  show '/api/v2/dags/canary/dagRuns?triggering_user_name_pattern=air'
  show '/api/v2/dags/canary/dagRuns?triggering_user_name_prefix_pattern=air'
  show '/api/v2/dags/canary/dagRuns?dag_id_pattern=can%7Cexample'
  show '/api/v2/dags/canary/dagRuns?dag_id_prefix_pattern=can'
  show '/api/v2/dags/canary/dagRuns?partition_key_pattern=2026-11-19'
  show '/api/v2/dags/~/dagRuns?partition_key_pattern=%7C'
  show '/api/v2/dags/~/dagRuns?partition_key_prefix_pattern=p%7C'
  show '/api/v2/dags/~/dagRuns?consuming_asset_pattern=f8_asset_name'
  show '/api/v2/dags/~/dagRuns?consuming_asset_pattern=S3%3A%2F%2Ff8'
  show '/api/v2/dags/~/dagRuns?consuming_asset_pattern=f8%25'
  show '/api/v2/dags/~/dagRuns?tags=alpha'
  show '/api/v2/dags/~/dagRuns?tags=alpha&tags=beta&tags_match_mode=any'
  show '/api/v2/dags/~/dagRuns?tags=alpha&tags=beta&tags_match_mode=all'
  show '/api/v2/dags/~/dagRuns?tags_match_mode=all'
  show '/api/v2/dags/~/dagRuns?state=failed&dag_id_pattern=can&bundle_version=v1'
  show '/api/v2/dags/~/dagRuns?unknown_key=ignored&limit=2'
  show '/api/v2/dags/~/dagRuns?fields=0'
  run_order '/api/v2/dags/~/dagRuns?order_by=-updated_at&limit=5'
  run_order '/api/v2/dags/~/dagRuns?order_by=conf&limit=5&cursor='
  raw '/api/v2/dags/~/dagRuns?state=failed&partition_date_gte=2026-11-19'
  raw '/api/v2/dags/canary/dagRuns?partition_date_gte=2026-11-19'
  raw '/api/v2/dags/canary/dagRuns?partition_date_lte=2026-11-20'
  raw '/api/v2/dags/canary/dagRuns?partition_date_gte=2026-11-19T12:00:00'
  raw '/api/v2/dags/canary/dagRuns?dag_version=x&tags_match_mode=nope&partition_date_gte=bad&limit=-1&offset=x'
  raw '/api/v2/dags/canary/dagRuns?tags_match_mode=nope'
  raw '/api/v2/dags/canary/dagRuns?duration_gte=z&updated_at_gt=bad&limit=-1'
  raw '/api/v2/dags/canary/dagRuns?conf_contains=x&order_by=nope'
  raw '/api/v2/dags/canary/dagRuns?order_by=nope&state=failed'
  raw '/api/v2/dags/nope/dagRuns?order_by=nope'

  # Every 3.4.1 task-instance list key, region/loop validation, wildcard scopes and 422 order.
  show "$TI?updated_at_gte=2026-11-19T00:00:06Z&updated_at_lte=2026-11-19T00:01:00Z"
  show "$TI?duration_gt=0.5"
  show "$TI?task_display_name_pattern=custom"
  show "$TI?task_display_name_prefix_pattern=Custom"
  show "$TI?dag_id_pattern=can%7Cexample"
  show "$TI?dag_id_prefix_pattern=can"
  show "$TI?run_id_pattern=list_filters"
  show "$TI?run_id_prefix_pattern=list_filters"
  show "$TI?pool_name_pattern=pool"
  show "$TI?pool_name_prefix_pattern=default"
  show "$TI?queue_name_pattern=default"
  show "$TI?queue_name_prefix_pattern=def"
  show "$TI?version_number=1"
  show "$TI?version_number=999"
  show "$TI?try_number=2"
  show "$TI?operator=BashOperator&operator=PythonOperator"
  show "$TI?operator_name_pattern=Custom"
  show "$TI?operator_name_prefix_pattern=Custom"
  show "$TI?rendered_map_index_pattern=label"
  show "$TI?rendered_map_index_prefix_pattern=label"
  show "$TI?region_id=00000000-0000-0000-0000-000000000000&region_index=-1"
  show "$TI?loop_id=does_not_exist"
  show "$TI?loop_id=does_not_exist&iteration=1"
  show "$TI?unknown_key=ignored&fields=0"
  show '/api/v2/dags/~/dagRuns/~/taskInstances?task_display_name_pattern=custom&dag_id_pattern=canary'
  show '/api/v2/dags/canary/dagRuns/~/taskInstances?state=failed'
  show '/api/v2/dags/~/dagRuns/list_filters_1/taskInstances?state=failed'
  raw '/api/v2/dags/~/dagRuns/list_filters_1/taskInstances?state=failed'
  raw "$TI?version_number=x&try_number=y&map_index=z&limit=-1&offset=-2&region_id=nope&region_index=-2&iteration=0"
  raw "$TI?iteration=1"
  raw '/api/v2/dags/~/dagRuns/~/taskInstances?loop_id=x'
  raw "$TI?region_index=0"
  raw "$TI?order_by=nope&iteration=1"
  raw "$TI?order_by=nope&region_index=0"
  raw "$TI?state=bogus&limit=-1"
  raw "$TI?order_by=nope&state=failed"
} >> /tmp/list-filters-out.txt
psql_q "update asset_event set partition_key='2026-11-19' where id=990802" >/dev/null
# The order matters here, unlike in `show`.
listed() {
  local path="$1"
  printf '### %s\n' "$path"
  local code
  code=$(curl -sS -o /tmp/list-filters-body.json -w '%{http_code}' \
    -H "Authorization: Bearer $REST" "$BASE$path")
  printf 'status=%s ' "$code"
  python3 - <<'PY'
import json
body = json.load(open("/tmp/list-filters-body.json"))
if "xcom_entries" in body:
    rows = [row["key"] for row in body["xcom_entries"]]
elif "dag_versions" in body:
    rows = ["%s:%s:%s" % (row["dag_id"], row["version_number"], row["bundle_name"]) for row in body["dag_versions"]]
else:
    rows = ["%s:%s" % (row["source_task_id"], row["partition_key"]) for row in body.get("asset_events", [])]
print("total=%s rows=%s" % (body.get("total_entries"), ",".join(rows)))
PY
}
# An archived attempt that kept its XCom: 3.4.1 lists only the current attempt's rows.
psql_q "insert into task_instance
        select (jsonb_populate_record(ti, jsonb_build_object(
                  'id', '00000000-0000-7000-8000-000000000408', 'working_set', null, 'try_number', 99))).*
          from task_instance ti
         where ti.dag_id='example_task_group' and ti.run_id='group_1'
           and ti.task_id='section_2.task_1' and ti.working_set;
        insert into xcom_v2 (id, task_instance_id, key, value, \"timestamp\", dag_result)
        values (gen_random_uuid(), '00000000-0000-7000-8000-000000000408', 'archived_only', '1'::jsonb,
                '2026-11-19T00:00:03Z', false)" >/dev/null
{
  # XCom filters and ordering, dagVersions filters and the asset event partition-key regexp.
  for query in order_by=key order_by=-key 'order_by=timestamp&order_by=-key' 'order_by=-run_after&order_by=key' \
      'order_by=map_index&order_by=-key' 'xcom_key=visible_key' 'xcom_key_pattern=VISIBLE%7Cflow' \
      'xcom_key_prefix_pattern=visible_' 'dag_display_name_pattern=task_group' 'dag_display_name_prefix_pattern=example' \
      'run_id_pattern=group' 'run_id_prefix_pattern=Group' 'task_id_pattern=task_1' 'task_id_prefix_pattern=section_2' \
      'map_index_filter=-1' 'map_index_filter=0' 'logical_date_gte=2026-11-19T00:00:00Z' 'logical_date_gt=2026-11-19T00:00:00Z' \
      'run_after_lte=2026-11-19T00:00:00Z' 'run_after_lt=2026-11-19T00:00:00Z' \
      'region_id=00000000-0000-0000-0000-000000000000' 'region_id=00000000-0000-0000-0000-000000000000&region_index=-1' \
      'unknown_key=ignored'; do
    listed "$XCOM?$query"
  done
  listed "$XCOM"
  listed "/api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries?xcom_key=archived_only"
  raw "$XCOM?region_index=0"
  raw "$XCOM?order_by=id"
  raw "$XCOM?region_index=0&order_by=id"
  raw "$XCOM?limit=-1&map_index_filter=x&logical_date_gte=bad&region_id=nope&region_index=-2"
  for query in version_number=1 version_number=999 bundle_name=dags-folder bundle_name=nope 'bundle_name=' \
      bundle_version=nope 'unknown_key=ignored'; do
    listed "/api/v2/dags/canary/dagVersions?$query"
  done
  raw '/api/v2/dags/canary/dagVersions?limit=-1&version_number=x'
  for query in 'partition_key_regexp_pattern=%5E2026' 'partition_key_regexp_pattern=11-%28%3F%3A18%7C19%29%24' \
      'partition_key_regexp_pattern=%5Enope' 'source_dag_id=canary&unknown_key=ignored'; do
    listed "/api/v2/assets/events?$query"
  done
} >> /tmp/list-filters-out.txt
if grep -q 'rows=.*archived_only' /tmp/list-filters-out.txt; then
  echo "an archived attempt's XCom was listed" >&2
  exit 1
fi
FELL_BACK='task_group_id|exclude_internal_keys|map_index|xcomEntries|dagVersions|assets/events'
if [ "$MODE" = "--rust" ] && [ -f "$FALLBACK_LOG" ] && grep -E "$FELL_BACK" "$FALLBACK_LOG" >/dev/null; then
  echo "a native list fell back to the original:" >&2
  grep -E "$FELL_BACK" "$FALLBACK_LOG" >&2
  exit 1
fi
if [ "$MODE" = "--rust" ] && [ -f "$FALLBACK_LOG" ] &&
   grep -E '^GET /api/v2/dags/[^ ]+/dagRuns' "$FALLBACK_LOG" >/dev/null; then
  echo "the DagRun/task-instance list family fell back to the original:" >&2
  grep -E '^GET /api/v2/dags/[^ ]+/dagRuns' "$FALLBACK_LOG" >&2
  exit 1
fi
if [ "$MODE" = "--rust" ] && [ -f "$FALLBACK_LOG" ] &&
   grep -E '^(GET|POST) (/api/v2/dags\?|/api/v2/dags$|/api/v2/dagTags|/api/v2/dagStats|/api/v2/dagWarnings)' "$FALLBACK_LOG" >/dev/null; then
  echo "the Dag list family fell back to the original:" >&2
  grep -E '^(GET|POST) (/api/v2/dags\?|/api/v2/dags$|/api/v2/dagTags|/api/v2/dagStats|/api/v2/dagWarnings)' "$FALLBACK_LOG" >&2
  exit 1
fi
cat /tmp/list-filters-out.txt
