#!/usr/bin/env bash
# Writes the front door answers natively without multi-team, under FAB: bulk Dag, Dag Run and
# Task Instance writes, Dag and Task Instance delete, XCom writes, the HITL response and asset
# event creation. Admin, a Viewer and a role limited to one Dag. Both sides start from the same
# runs (made on the original, scheduler stopped) and must give the same statuses, bodies, rows and
# audit rows; the front door fallback log must stay empty.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -v ON_ERROR_STOP=1 -c "$1" < /dev/null; }
airflow_cli() { $COMPOSE exec -T airflow-apiserver airflow "$@" >/dev/null; }
ORIGINAL="http://localhost:8080"
BASE="$ORIGINAL"
FALLBACK_LOG=/tmp/native-writes-fallback.log
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  # The bundled examples register listeners and partition mappers, which rightly keep bulk run and
  # task writes and asset events on the original; the native path is the one without them.
  (AIRFLOW__CORE__LOAD_EXAMPLES=False PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/native-writes-front.log 2>&1 &)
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
# Neither may change a row under the comparison (the dag-processor would bring a deleted Dag back).
$COMPOSE stop airflow-scheduler airflow-dag-processor >/dev/null
OTHER="$(psql_q "select dag_id from dag where dag_id <> 'canary' order by 1 limit 1")"
OTHER="${OTHER:-no_such_dag}"
airflow_cli roles create canary_writer
airflow_cli roles add-perms canary_writer -r 'DAG:canary' -a can_read can_edit can_delete
airflow_cli roles add-perms canary_writer -r 'DAG Runs' 'Task Instances' XComs 'HITL Detail' \
  -a can_read can_create can_edit can_delete
airflow_cli users create --username nw_writer --role canary_writer --firstname Canary --lastname Writer --email nw_writer@example.com --password writerpw
airflow_cli users create --username nw_viewer --role Viewer --firstname Viewer --lastname Only --email nw_viewer@example.com --password viewerpw
login() {
  curl -sS -H 'Content-Type: application/json' \
    -d "{\"username\":\"$1\",\"password\":\"$2\"}" "$ORIGINAL/auth/token" |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["access_token"])'
}
ADMIN="$(cat .dev-token)"
WRITER="$(login nw_writer writerpw)"
VIEWER="$(login nw_viewer viewerpw)"

day=1
for run in n1 n2 n3 n4; do
  curl -sSf -o /dev/null -X POST -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$run\",\"logical_date\":\"2026-11-0${day}T00:00:00Z\"}" \
    "$ORIGINAL/api/v2/dags/canary/dagRuns"
  day=$((day + 1))
done
psql_q "update task_instance set state = 'awaiting_input', next_method = 'execute_complete'
         where dag_id = 'canary' and run_id = 'n3' and task_id in ('bash', 'produce', 'consume')" >/dev/null
psql_q "insert into hitl_detail (ti_id, options, subject, multiple, params, assignees, created_at, params_input)
        select id, '[\"Approve\", \"Reject\"]', 'ok?', false, '{}',
               case task_id when 'produce' then '[{\"id\": \"999\", \"name\": \"someone\"}]'::json
                            else '[]'::json end,
               '2026-11-01T00:00:00Z', '{}'
          from task_instance
         where dag_id = 'canary' and run_id = 'n3' and task_id in ('bash', 'produce', 'consume')" >/dev/null
psql_q "insert into asset (id, name, uri, \"group\", extra, created_at, updated_at)
        values (990001, 'nw_asset', 's3://nw/asset', 'asset', '{}', now(), now())" >/dev/null
psql_q "delete from log" >/dev/null

normalize() {
  sed -E -e 's/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/<id>/g' \
    -e 's/20[0-9]{2}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|\+[0-9:]+)?/<t>/g' \
    -e 's/(look for ID )[A-Za-z0-9]{8}/\1<id>/g' \
    -e 's/"(duration|last_parse_duration)":[0-9.e-]+/"\1":<d>/g' \
    -e 's/"(id|asset_event_id)":[0-9]+/"\1":<n>/g' -e 's/("timestamp": )[0-9.]+/\1<n>/g'
}
hit() { # who method path [body]
  local who="$1" method="$2" path="$3" body="${4:-}" token="$ADMIN" code
  [ "$who" = writer ] && token="$WRITER"
  [ "$who" = viewer ] && token="$VIEWER"
  local args=(-sS -o /tmp/native-writes-body -w '%{http_code}' -X "$method" -H "Authorization: Bearer $token")
  [ -z "$body" ] || args+=(-H 'Content-Type: application/json' -d "$body")
  code="$(curl "${args[@]}" "$BASE$path")"
  printf '### %s %s %s %s\nstatus=%s\n' "$who" "$method" "$path" "$body" "$code"
  normalize < /tmp/native-writes-body
  echo
}
rows() {
  printf '## rows after %s\n' "$1"
  psql_q "select 'dag|' || dag_id || '|' || is_paused || '|' || is_draining from dag order by dag_id"
  psql_q "select 'run|' || r.dag_id || '|' || r.run_id || '|' || r.state || '|' || (r.end_date is not null)
                 || '|' || coalesce(n.content, '-') || '|' || coalesce(n.user_id, '-')
            from dag_run r left join dag_run_note n on n.dag_run_id = r.id order by r.dag_id, r.run_id"
  psql_q "select 'ti|' || t.dag_id || '|' || t.run_id || '|' || t.task_id || '|' || coalesce(t.state, '-')
                 || '|' || t.try_number || '|' || coalesce(t.working_set::text, '-') || '|'
                 || coalesce(t.next_method, '-') || '|' || coalesce(n.content, '-')
            from task_instance t left join task_instance_note n on n.ti_id = t.id
           order by t.dag_id, t.run_id, t.task_id, t.try_number, t.working_set"
  psql_q "select 'xcom|' || t.run_id || '|' || t.task_id || '|' || x.key || '|' || coalesce(x.value::text, '-')
            from xcom_v2 x join task_instance t on t.id = x.task_instance_id order by 1"
  psql_q "select 'hitl|' || t.task_id || '|' || coalesce(h.chosen_options::text, '-') || '|'
                 || coalesce(h.params_input::text, '-') || '|' || coalesce(h.responded_by::text, '-')
                 || '|' || coalesce((t.next_kwargs::jsonb #- '{__var,event,__var,responded_at}')::text, '-')
            from hitl_detail h join task_instance t on t.id = h.ti_id order by 1" | normalize
  psql_q "select 'event|' || asset_id || '|' || extra::text || '|' || coalesce(partition_key, '-') || '|'
                 || coalesce(source_dag_id, '-') from asset_event order by id"
  psql_q "select 'log|' || coalesce(event, '-') || '|' || coalesce(owner, '-') || '|'
                 || coalesce(owner_display_name, '-') || '|' || coalesce(dag_id, '-') || '|'
                 || coalesce(run_id, '-') || '|' || coalesce(task_id, '-') || '|' || coalesce(extra, '-')
            from log order by id" | normalize
}

C=/api/v2/dags/canary
TI="$C/dagRuns/n1/taskInstances"
XCOM="$TI/produce/xcomEntries"
HITL="$C/dagRuns/n3/taskInstances"
{
  echo '# bulk dags'
  for who in viewer writer admin; do
    hit "$who" PATCH '/api/v2/dags?dag_id_pattern=canary' '{"is_paused":true}'
    hit "$who" PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","entities":[{"dag_id":"canary","is_paused":false}]}]}'
    hit "$who" PATCH /api/v2/dags/bulk "{\"actions\":[{\"action\":\"update\",\"entities\":[{\"dag_id\":\"$OTHER\",\"is_paused\":true}]}]}"
  done
  # limit=0: every Dag is patched, and the unordered page (heap order) stays out of the answer.
  hit admin PATCH '/api/v2/dags?dag_id_pattern=~&update_mask=is_paused&limit=0' '{"is_paused":false}'
  hit admin PATCH '/api/v2/dags?dag_id_pattern=canary' '{"nope":1}'
  # The prefix is case-sensitive: only the lower-case one names canary.
  for prefix in CANAR canar; do
    hit admin PATCH "/api/v2/dags?dag_id_pattern=~&dag_id_prefix_pattern=$prefix&limit=0" '{"is_paused":true}'
    psql_q "select 'paused|' || dag_id || '|' || is_paused from dag where dag_id = 'canary'"
  done
  # The page is read before the update, so the filtered-on state does not empty it.
  hit admin PATCH '/api/v2/dags?dag_id_pattern=canary&paused=false' '{"is_paused":true}'
  hit admin PATCH /api/v2/dags/bulk '{"actions":[{"action":"update","entities":[{"dag_id":"nope","is_paused":true}]}]}'
  hit admin PATCH /api/v2/dags/bulk '{"actions":[{"action":"delete","entities":["nope"]}]}'
  rows 'bulk dags'

  echo '# bulk dag runs'
  for who in viewer writer admin; do
    hit "$who" PATCH "$C/dagRuns" '{"actions":[{"action":"update","entities":[{"dag_run_id":"n2","state":"failed","note":"by bulk"}]}]}'
  done
  hit writer PATCH "/api/v2/dags/$OTHER/dagRuns" '{"actions":[{"action":"delete","entities":["n1"]}]}'
  hit writer PATCH '/api/v2/dags/~/dagRuns' '{"actions":[{"action":"update","entities":[{"dag_id":"canary","dag_run_id":"n2","state":"success"}]}]}'
  hit admin PATCH "$C/dagRuns" '{"actions":[{"action":"update","entities":[{"dag_run_id":"missing","state":"success"}]}]}'
  hit admin PATCH "$C/dagRuns" '{"actions":[{"action":"delete","entities":["n4"]},{"action":"delete","action_on_non_existence":"skip","entities":["missing"]}]}'
  hit admin PATCH "$C/dagRuns" '{"actions":[{"action":"create","entities":[{"dag_run_id":"x"}]}]}'
  rows 'bulk dag runs'

  echo '# bulk task instances'
  for who in viewer writer admin; do
    hit "$who" PATCH "$TI" '{"actions":[{"action":"update","entities":[{"task_id":"produce","new_state":"success","note":"by bulk"}]}]}'
  done
  hit writer PATCH "/api/v2/dags/$OTHER/dagRuns/n1/taskInstances" '{"actions":[{"action":"delete","entities":["produce"]}]}'
  hit admin PATCH "$TI" '{"actions":[{"action":"update","entities":[{"task_id":"missing","new_state":"failed"}]}]}'
  hit admin PATCH "$TI" '{"actions":[{"action":"delete","entities":[{"task_id":"flaky","map_index":-1}]}]}'
  hit admin PATCH "$TI" '{"actions":[{"action":"create","entities":[{"task_id":"x"}]}]}'
  # A mapped task's rows sit in the task's own expansion region.
  psql_q "insert into dynamic_region (id, dag_id, run_id, node_id, family_root_id, path, resumes_from_index, slot_key, created_at)
          values ('00000000-0000-4000-8000-0000000000a1', 'canary', 'n2', 'flaky',
                  '00000000-0000-4000-8000-0000000000a1', ''::bytea, 0, '\\xa1', now());
          update task_instance set region_id = '00000000-0000-4000-8000-0000000000a1', region_index = 0
           where dag_id = 'canary' and run_id = 'n2' and task_id = 'flaky'" >/dev/null
  hit admin PATCH "$C/dagRuns/n2/taskInstances" '{"actions":[{"action":"delete","entities":[{"task_id":"flaky","map_index":0}]}]}'
  rows 'bulk task instances'

  # A loop group, on a Dag written straight to the database (serialized by 3.4.1, nothing parses
  # it). "All map indexes" reads Dag x run x task over every such entity, so body.step of run r2,
  # which does not exist, pulls the loop rows of r1 into the batch of `m`.
  psql_q "insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type, partition_mapper_info,
                           max_active_tasks, max_consecutive_failed_dag_runs, has_task_concurrency_limits)
            select 'bulk_regions', true, false, bundle_name, '/opt/airflow/dags/bulk_regions.py',
                   'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false from dag where dag_id = 'canary';
          insert into dag_version (id, version_number, dag_id, bundle_name, created_at, last_updated)
            select '00000000-0000-4000-8000-000000000001', 1, dag_id, bundle_name, now(), now()
              from dag where dag_id = 'bulk_regions';
          insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash, dag_version_id)
            values ('00000000-0000-4000-8000-000000000002', 'bulk_regions',
                    '$(cat crates/airflow-dags/tests/fixtures/bulk_regions.json)', now(), now(),
                    '0123456789abcdef0123456789abcdef', '00000000-0000-4000-8000-000000000001');
          insert into dag_run (dag_id, run_id, run_type, run_after, state, conf, created_at, updated_at)
            values ('bulk_regions', 'r1', 'manual', now(), 'success', '{}', now(), now());
          insert into dynamic_region (id, dag_id, run_id, node_id, family_root_id, path, resumes_from_index, slot_key, created_at)
            values ('00000000-0000-4000-8000-0000000000b1', 'bulk_regions', 'r1', 'm',
                    '00000000-0000-4000-8000-0000000000b1', ''::bytea, 0, '\\xb1', now()),
                   ('00000000-0000-4000-8000-0000000000b2', 'bulk_regions', 'r1', 'body',
                    '00000000-0000-4000-8000-0000000000b2', ''::bytea, 0, '\\xb2', now());
          insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool, pool_slots, state,
                                     working_set, region_id, region_index, dag_version_id, queue, priority_weight,
                                     hostname, unixname, task_display_name, custom_operator_name)
            select gen_random_uuid(), task, 'bulk_regions', 'r1', 1, 0, 'default_pool', 1, 'success', true,
                   region::uuid, n, '00000000-0000-4000-8000-000000000001', 'default', 1, '', '', task, '@task'
              from (values ('m', '00000000-0000-4000-8000-0000000000b1', 0),
                           ('body.step', '00000000-0000-4000-8000-0000000000b2', 0),
                           ('body.step', '00000000-0000-4000-8000-0000000000b2', 1)) t(task, region, n)" >/dev/null
  LOOP=/api/v2/dags/bulk_regions/dagRuns/r1/taskInstances
  for action in delete update; do
    for entities in '{"task_id":"body.step"}' '{"task_id":"body.step","map_index":-1}' '{"task_id":"m"},{"task_id":"body.step","dag_run_id":"r2"}'; do
      hit admin PATCH "$LOOP" "{\"actions\":[{\"action\":\"$action\",\"entities\":[$entities]}]}"
    done
  done
  psql_q "select 'loop|' || task_id || '|' || region_index from task_instance where dag_id = 'bulk_regions' order by 1"
  psql_q "delete from dag_run where dag_id = 'bulk_regions';
          delete from dynamic_region where dag_id = 'bulk_regions';
          delete from serialized_dag where dag_id = 'bulk_regions';
          delete from dag_version where dag_id = 'bulk_regions';
          delete from dag where dag_id = 'bulk_regions'" >/dev/null

  echo '# delete task instance'
  hit viewer DELETE "$TI/consume"
  hit writer DELETE "/api/v2/dags/$OTHER/dagRuns/n1/taskInstances/consume"
  hit writer DELETE "$TI/consume"
  hit admin DELETE "$TI/consume"
  hit admin DELETE "$TI/bash?map_index=3"
  hit admin DELETE "$C/dagRuns/missing/taskInstances/bash"
  rows 'delete task instance'

  echo '# xcom'
  for who in viewer writer admin; do
    hit "$who" POST "$XCOM" '{"key":"nw","value":{"a":1}}'
  done
  hit admin POST "$XCOM" '{"key":"nw_admin","value":"text"}'
  hit admin POST "$XCOM" '{"value":1}'
  hit admin POST "$C/dagRuns/missing/taskInstances/produce/xcomEntries" '{"key":"k","value":1}'
  for who in viewer writer; do
    hit "$who" PATCH "$XCOM/nw" '{"value":[1,2]}'
  done
  hit admin PATCH "$XCOM/missing" '{"value":1}'
  hit viewer DELETE "$XCOM/nw"
  hit writer DELETE "$XCOM/nw"
  hit admin DELETE "$XCOM/nw"
  rows xcom

  echo '# hitl'
  hit viewer PATCH "$HITL/bash/-1/hitlDetails" '{"chosen_options":["Approve"]}'
  hit admin PATCH "$HITL/bash/-1/hitlDetails" '{"chosen_options":["Maybe"]}'
  hit admin PATCH "$HITL/bash/-1/hitlDetails" '{"chosen_options":["Approve","Reject"]}'
  hit admin PATCH "$HITL/bash/-1/hitlDetails" '{"chosen_options":[]}'
  hit writer PATCH "$HITL/produce/-1/hitlDetails" '{"chosen_options":["Approve"]}'
  hit writer PATCH "$HITL/bash/-1/hitlDetails" '{"chosen_options":["Approve"],"params_input":{}}'
  hit admin PATCH "$HITL/bash/-1/hitlDetails" '{"chosen_options":["Reject"]}'
  hit admin PATCH "$HITL/flaky/-1/hitlDetails" '{"chosen_options":["Reject"]}'
  hit admin PATCH "$HITL/consume/-1/hitlDetails" '{"chosen_options":["Reject"]}'
  rows hitl

  echo '# asset events'
  hit viewer POST /api/v2/assets/events '{"asset_id":990001}'
  hit writer POST /api/v2/assets/events '{"asset_id":990001}'
  hit admin POST /api/v2/assets/events '{"asset_id":990001,"extra":{"a":1}}'
  hit admin POST /api/v2/assets/events '{"asset_id":424242}'
  hit admin POST /api/v2/assets/events '{}'
  rows 'asset events'

  echo '# delete dag'
  hit viewer DELETE "$C"
  hit writer DELETE "/api/v2/dags/$OTHER"
  psql_q "update task_instance set state = 'running' where dag_id = 'canary' and run_id = 'n1' and task_id = 'bash'" >/dev/null
  hit writer DELETE "$C"
  psql_q "update task_instance set state = null where dag_id = 'canary' and run_id = 'n1' and task_id = 'bash'" >/dev/null
  hit writer DELETE "$C"
  hit admin DELETE "$C"
  rows 'delete dag'
  psql_q "select 'left|' || (select count(*) from dag_version where dag_id = 'canary') || '|'
                 || (select count(*) from serialized_dag where dag_id = 'canary')"
} > /tmp/native-writes-out.txt

if [ "$MODE" = "--rust" ] && [ -s "$FALLBACK_LOG" ]; then
  echo "writes fell back to the original:" >&2
  cat "$FALLBACK_LOG" >&2
  exit 1
fi
cat /tmp/native-writes-out.txt
