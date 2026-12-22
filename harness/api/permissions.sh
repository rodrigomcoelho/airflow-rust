#!/usr/bin/env bash
# FAB authorization: a Viewer user must read what the reference lets it read and get the same 403
# `{"detail":"Forbidden"}` on the rest. The admin/dev token is covered by the corpus.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

MODE="${1:-original}"
BASE="http://localhost:8080"
RUST_PORT="${PERMISSIONS_RUST_PORT:-18080}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  (PORT="$RUST_PORT" sh scripts/run-rust-server.sh > "/tmp/permissions-front-$RUST_PORT.log" 2>&1 &)
  for _ in $(seq 1 60); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' "http://localhost:$RUST_PORT/api/v2/version" || true)
    [ "$code" = "200" ] && break
    sleep 1
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
  BASE="http://localhost:$RUST_PORT"
fi
cleanup() {
  kill_own target/debug/run-original-stack
  $COMPOSE start airflow-dag-processor >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
# The dag-processor reconciles Dag and import-error rows while a scenario seeds them; keep the
# seeded rows for the duration of the API checks, like ops-reads.sh does.
$COMPOSE stop airflow-dag-processor >/dev/null 2>&1 || true
sh scripts/run-original-cli.sh users create --username viewer_user --firstname Viewer \
  --lastname User --email viewer@example.com --role Viewer --password viewerpw >/dev/null 2>&1
TOKEN=$(curl -sS -X POST -H 'Content-Type: application/json' \
  -d '{"username":"viewer_user","password":"viewerpw"}' "$BASE/auth/token" \
  | .venv/bin/python -c 'import json,sys;print(json.load(sys.stdin)["access_token"])')

check() {
  local spec="$1" body="${2:-}"
  local method="${spec%% *}" path="${spec#* }"
  local code
  if [ -n "$body" ]; then
    code=$(curl -sS -o /tmp/permissions-body.json -w '%{http_code}' -X "$method" \
      -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d "$body" "$BASE$path")
  else
    code=$(curl -sS -o /tmp/permissions-body.json -w '%{http_code}' -X "$method" \
      -H "Authorization: Bearer $TOKEN" "$BASE$path")
  fi
  printf '%s -> %s' "$spec" "$code"
  [ "$code" = "403" ] && printf ' %s' "$(cat /tmp/permissions-body.json)"
  printf '\n'
}

{
  check 'GET /api/v2/dags'
  check 'GET /api/v2/dags/canary'
  check 'GET /api/v2/dags/canary/details'
  check 'GET /api/v2/dags/canary/tasks'
  check 'GET /api/v2/dags/canary/dagVersions'
  check 'GET /api/v2/dags/canary/dagRuns'
  check 'GET /api/v2/dags/canary/dagRuns/canary_manual_1/taskInstances'
  check 'GET /api/v2/dags/canary/dagRuns/canary_manual_1/taskInstances/bash/xcomEntries'
  check 'GET /api/v2/dags/~/dagRuns/~/hitlDetails'
  check 'GET /api/v2/dags/canary/dagRuns/canary_manual_1/hitlDetails'
  check 'GET /api/v2/dagSources/canary'
  check 'GET /api/v2/dagStats'
  check 'GET /api/v2/dagTags'
  check 'GET /api/v2/dagBundles'
  check 'GET /api/v2/dagBundles/canary'
  check 'GET /api/v2/dagBundles/canary/files'
  check 'GET /ui/dagBundles/count'
  check 'GET /api/v2/dagWarnings'
  check 'PATCH /api/v2/dags/canary' '{}'
  check 'POST /api/v2/dags/canary/dagRuns' '{}'
  check 'POST /api/v2/dags/canary/favorite'
  check 'POST /api/v2/dags/canary/unfavorite'
  check 'GET /api/v2/variables'
  check 'POST /api/v2/variables' '{}'
  check 'GET /api/v2/connections'
  check 'GET /api/v2/config'
  check 'GET /api/v2/eventLogs'
  check 'GET /api/v2/pools'
  check 'POST /api/v2/pools' '{}'
  check 'GET /api/v2/assets'
  check 'GET /api/v2/assets/aliases'
  check 'GET /api/v2/backfills?dag_id=canary'
  check 'GET /api/v2/importErrors'
  check 'GET /api/v2/jobs'
  printf 'no-token /api/v2/dags -> %s\n' \
    "$(curl -sS -o /dev/null -w '%{http_code}' "$BASE/api/v2/dags")"
} > /tmp/permissions-out.txt
cat /tmp/permissions-out.txt

# A FAB role limited to one Dag: the native wildcard DagRun/task-instance lists must return only
# that Dag's rows and total_entries across every F8 filter, with no leak of the other Dag.
sh scripts/run-original-cli.sh users create --username f8_reader --firstname F8 --lastname Reader \
  --email f8@example.com --role Viewer --password f8pw >/dev/null 2>&1
psql_q "insert into ab_role (id, name)
          select (select coalesce(max(id), 0) + 1 from ab_role), 'f8_one_dag'
           where not exists (select 1 from ab_role where name='f8_one_dag');
        delete from ab_user_role where user_id=(select id from ab_user where username='f8_reader');
        insert into ab_user_role (id, user_id, role_id)
          select (select coalesce(max(id), 0) + 1 from ab_user_role), u.id, r.id
            from ab_user u, ab_role r
           where u.username='f8_reader' and r.name='f8_one_dag';
        insert into ab_view_menu (id, name)
          select (select coalesce(max(id), 0) + 1 from ab_view_menu), 'DAG:canary'
           where not exists (select 1 from ab_view_menu where name='DAG:canary');
        insert into ab_permission_view (id, permission_id, view_menu_id)
          select (select coalesce(max(id), 0) from ab_permission_view) + row_number() over (order by p.id, vm.id),
                 p.id, vm.id
            from ab_permission p, ab_view_menu vm
           where p.name='can_read'
             and vm.name in ('DAG:canary', 'DAG Runs', 'Task Instances', 'XComs', 'HITL Detail', 'Audit Logs', 'ImportError', 'Assets', 'Asset Aliases')
             and not exists (select 1 from ab_permission_view pv
                              where pv.permission_id=p.id and pv.view_menu_id=vm.id);
        insert into ab_permission_view_role (id, permission_view_id, role_id)
          select (select coalesce(max(id), 0) from ab_permission_view_role) + row_number() over (order by pv.id),
                 pv.id, r.id
            from ab_permission_view pv
            join ab_permission p on p.id=pv.permission_id and p.name='can_read'
            join ab_view_menu vm on vm.id=pv.view_menu_id
            cross join ab_role r
           where vm.name in ('DAG:canary', 'DAG Runs', 'Task Instances', 'XComs', 'HITL Detail', 'Audit Logs', 'ImportError', 'Assets', 'Asset Aliases')
             and r.name='f8_one_dag'
             and not exists (select 1 from ab_permission_view_role x
                              where x.permission_view_id=pv.id and x.role_id=r.id);" >/dev/null
F8_TOKEN=$(curl -sS -X POST -H 'Content-Type: application/json' \
  -d '{"username":"f8_reader","password":"f8pw"}' "$BASE/auth/token" \
  | .venv/bin/python -c 'import json,sys;print(json.load(sys.stdin)["access_token"])')
# Give the readable Dag and a second Dag matching rows, so the restricted wildcard answers must
# return the canary rows and never the other Dag's rows.
psql_q "insert into dag_run (dag_id, run_id, run_type, state, run_after, logical_date, start_date,
                            end_date, updated_at, conf, bundle_version, partition_key)
        values
          ('canary', 'f8_run_1', 'manual', 'failed', '2026-11-19T00:00:00Z',
           '2026-11-19T00:00:00Z', '2026-11-19T00:00:01Z', '2026-11-19T00:00:02Z',
           '2026-11-19T00:00:05Z', '{\"team\":\"ops\"}'::jsonb, 'v1', '2026-11-19'),
          ('example_task_group', 'f8_run_1', 'manual', 'failed', '2026-11-19T00:00:00Z',
           '2026-11-19T00:00:00Z', '2026-11-19T00:00:01Z', '2026-11-19T00:00:02Z',
           '2026-11-19T00:00:05Z', '{\"team\":\"ops\"}'::jsonb, 'v1', '2026-11-19')
        on conflict (dag_id, run_id) do nothing;
        insert into task_instance (id, task_id, dag_id, run_id, region_index, region_id, try_number,
                                   max_tries, working_set, pool, pool_slots, queue, priority_weight,
                                   operator, custom_operator_name, state, start_date, end_date,
                                   duration, updated_at, task_display_name, executor, dag_version_id)
        values
          ('f8000000-0000-4000-8000-000000000001', 'bash', 'canary', 'f8_run_1', -1,
           '00000000-0000-0000-0000-000000000000', 1, 0, true, 'default_pool', 1, 'default', 1,
           'BashOperator', 'Bash', 'failed', '2026-11-19T00:00:03Z', '2026-11-19T00:00:04Z',
           1, '2026-11-19T00:00:05Z', 'Bash', 'LocalExecutor',
           (select id from dag_version where dag_id='canary' order by version_number desc limit 1)),
          ('f8000000-0000-4000-8000-000000000002', 'bash', 'example_task_group', 'f8_run_1', -1,
           '00000000-0000-0000-0000-000000000000', 1, 0, true, 'default_pool', 1, 'default', 1,
           'BashOperator', 'Bash', 'failed', '2026-11-19T00:00:03Z', '2026-11-19T00:00:04Z',
           1, '2026-11-19T00:00:05Z', 'Bash', 'LocalExecutor',
           (select id from dag_version where dag_id='example_task_group' order by version_number desc limit 1))
        on conflict (id) do nothing;
        insert into dag_tag (name, dag_id) values
          ('alpha', 'canary'), ('alpha', 'example_task_group')
        on conflict do nothing" >/dev/null
CANARY_RUNS="$(psql_q "select count(*) from dag_run where dag_id='canary'")"
CANARY_TIS="$(psql_q "select count(*) from task_instance where dag_id='canary' and working_set")"
[ "$CANARY_RUNS" -ge 1 ] && [ "$CANARY_TIS" -ge 1 ] || {
  echo "F8 restricted-reader fixture did not seed the canary rows" >&2; exit 1; }

f8_get() {
  local path="$1" want_total="${2:-}"
  printf '### %s\n' "$path"
  local code
  code=$(curl -sS -o /tmp/permissions-f8.json -w '%{http_code}' \
    -H "Authorization: Bearer $F8_TOKEN" "$BASE$path")
  printf 'status=%s\n' "$code"
  cat /tmp/permissions-f8.json
  echo
  python3 - /tmp/permissions-f8.json "$want_total" <<'PY'
import json, sys
raw = open(sys.argv[1]).read()
assert '"dag_id":"example_task_group"' not in raw, "leaked another Dag row"
if raw.strip().startswith("{"):
    try:
        body = json.loads(raw)
    except json.JSONDecodeError:
        body = {}
    rows = body.get("dag_runs", body.get("task_instances", []))
    for row in rows:
        assert row.get("dag_id") == "canary", f"leaked row for {row.get('dag_id')}"
    if sys.argv[2]:
        expected = int(sys.argv[2])
        assert body.get("total_entries") == expected, (
            f"total_entries {body.get('total_entries')} != canary count {expected}")
        if expected:
            assert len(rows) == expected, f"returned {len(rows)} rows, expected {expected}"
PY
}

f8_get '/api/v2/dags/~/dagRuns?limit=100' "$CANARY_RUNS"
f8_get '/api/v2/dags/~/dagRuns/~/taskInstances?limit=100' "$CANARY_TIS"
for path in \
  '/api/v2/dags/~/dagRuns?state=failed' \
  '/api/v2/dags/~/dagRuns?run_type=manual' \
  '/api/v2/dags/~/dagRuns?duration_gte=0.5' \
  '/api/v2/dags/~/dagRuns?updated_at_gte=2026-11-19T00:00:00Z' \
  '/api/v2/dags/~/dagRuns?conf_contains=x' \
  '/api/v2/dags/~/dagRuns?dag_version=1' \
  '/api/v2/dags/~/dagRuns?bundle_version=x' \
  '/api/v2/dags/~/dagRuns?teams=team_x' \
  '/api/v2/dags/~/dagRuns?tags=alpha&tags_match_mode=all' \
  '/api/v2/dags/~/dagRuns?run_id_pattern=canary' \
  '/api/v2/dags/~/dagRuns?run_id_prefix_pattern=canary' \
  '/api/v2/dags/~/dagRuns?triggering_user_name_pattern=air' \
  '/api/v2/dags/~/dagRuns?triggering_user_name_prefix_pattern=air' \
  '/api/v2/dags/~/dagRuns?dag_id_pattern=can' \
  '/api/v2/dags/~/dagRuns?dag_id_prefix_pattern=can' \
  '/api/v2/dags/~/dagRuns?partition_key_pattern=2026' \
  '/api/v2/dags/~/dagRuns?partition_key_prefix_pattern=20' \
  '/api/v2/dags/~/dagRuns?consuming_asset_pattern=asset' \
  '/api/v2/dags/~/dagRuns?limit=2&offset=1&cursor=' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?state=failed' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?task_id=bash' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?map_index=-1' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?run_after_gte=2026-01-01T00:00:00Z' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?logical_date_lte=2026-12-31T00:00:00Z' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?start_date_gte=2026-01-01T00:00:00Z' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?end_date_lte=2026-12-31T00:00:00Z' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?updated_at_gte=2026-01-01T00:00:00Z' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?duration_gte=0.5' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?task_display_name_pattern=bash' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?task_display_name_prefix_pattern=ba' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?dag_id_pattern=can' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?dag_id_prefix_pattern=can' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?run_id_pattern=canary' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?run_id_prefix_pattern=canary' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?pool=default_pool' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?pool_name_pattern=default' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?pool_name_prefix_pattern=def' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?queue=default' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?queue_name_pattern=default' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?queue_name_prefix_pattern=def' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?executor=LocalExecutor' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?version_number=1' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?teams=team_x' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?try_number=1' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?operator=BashOperator' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?operator_name_pattern=Bash' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?operator_name_prefix_pattern=Bash' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?rendered_map_index_pattern=0' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?rendered_map_index_prefix_pattern=0' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?region_id=00000000-0000-0000-0000-000000000000&region_index=-1' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?limit=2&offset=1&cursor=' \
  '/api/v2/dags/canary/dagRuns/~/taskInstances?state=failed' \
  '/api/v2/dags/~/dagRuns/canary_manual_1/taskInstances?state=failed' \
  '/api/v2/dags/canary/dagRuns/canary_manual_1/taskInstances?state=failed' \
  '/api/v2/dags/~/dagRuns?dag_version=x&tags_match_mode=nope&partition_date_gte=bad&limit=-1&offset=x' \
  '/api/v2/dags/~/dagRuns?partition_date_gte=2026-11-19' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?version_number=x&try_number=y&map_index=z&limit=-1&offset=-2&region_id=nope&region_index=-2&iteration=0' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?iteration=1' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?region_index=0' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?loop_id=x' \
  '/api/v2/dags/~/dagRuns/~/taskInstances?task_group_id=section_1' \
  '/api/v2/dags/example_task_group/dagRuns' \
  '/api/v2/dags/example_task_group/dagRuns/group_1/taskInstances'; do
  f8_get "$path"
done

# F6 restricted readers: one FAB role limited to `canary` across every native readable-Dag
# filter, a role with the entity permissions but no readable Dag, a role with both All views,
# and admin. Every answer is diffed against the reference; the assertions reject the second
# Dag's rows, counts, ids, stacktraces and nested asset references.
fab_role_user() {
  local username="$1" password="$2" role="$3"
  shift 3
  sh scripts/run-original-cli.sh users create --username "$username" --firstname F6 \
    --lastname Reader --email "$username@example.com" --role Viewer --password "$password" >/dev/null 2>&1
  local values="" views="" view
  for view in "$@"; do
    values+="${values:+,}('$view')"
    views+="${views:+,}'$view'"
  done
  psql_q "
    insert into ab_role (id, name)
      select (select coalesce(max(id), 0) + 1 from ab_role), '$role'
       where not exists (select 1 from ab_role where name='$role');
    delete from ab_user_role where user_id=(select id from ab_user where username='$username');
    insert into ab_user_role (id, user_id, role_id)
      select (select coalesce(max(id), 0) + 1 from ab_user_role), u.id, r.id
        from ab_user u, ab_role r
       where u.username='$username' and r.name='$role';
    insert into ab_view_menu (id, name)
      select (select coalesce(max(id), 0) from ab_view_menu) + row_number() over (order by v.name), v.name
        from (values $values) as v(name)
       where not exists (select 1 from ab_view_menu vm where vm.name=v.name);
    insert into ab_permission_view (id, permission_id, view_menu_id)
      select (select coalesce(max(id), 0) from ab_permission_view) + row_number() over (order by p.id, vm.id),
             p.id, vm.id
        from ab_permission p, ab_view_menu vm
       where p.name='can_read'
         and vm.name in ($views)
         and not exists (select 1 from ab_permission_view pv
                          where pv.permission_id=p.id and pv.view_menu_id=vm.id);
    insert into ab_permission_view_role (id, permission_view_id, role_id)
      select (select coalesce(max(id), 0) from ab_permission_view_role) + row_number() over (order by pv.id),
             pv.id, r.id
        from ab_permission_view pv
        join ab_permission p on p.id=pv.permission_id and p.name='can_read'
        join ab_view_menu vm on vm.id=pv.view_menu_id
        cross join ab_role r
       where vm.name in ($views)
         and r.name='$role'
         and not exists (select 1 from ab_permission_view_role x
                          where x.permission_view_id=pv.id and x.role_id=r.id);" >/dev/null
}

f6_login() {
  curl -sS -X POST -H 'Content-Type: application/json' \
    -d "{\"username\":\"$1\",\"password\":\"$2\"}" "$BASE/auth/token" \
    | .venv/bin/python -c 'import json,sys;print(json.load(sys.stdin)["access_token"])'
}

F6_ENTITY_VIEWS=('DAG Runs' 'Task Instances' 'XComs' 'HITL Detail' 'Audit Logs' 'ImportError' 'Assets' 'Asset Aliases')
fab_role_user f6_nodag f6pw f6_nodag_role "${F6_ENTITY_VIEWS[@]}"
fab_role_user f6_all f6pw f6_all_views "DAG:canary" "${F6_ENTITY_VIEWS[@]}" 'All Import Errors' 'All Audit Logs'
sh scripts/run-original-cli.sh users create --username f6_admin --firstname F6 --lastname Admin \
  --email f6_admin@example.com --role Admin --password f6pw >/dev/null 2>&1
F6_NODAG_TOKEN="$(f6_login f6_nodag f6pw)"
F6_ALL_TOKEN="$(f6_login f6_all f6pw)"
F6_ADMIN_TOKEN="$(f6_login f6_admin f6pw)"

# Put an unreadable Dag (`example_display_name`) in canary's file so the per-file import-error
# redaction has a co-located unreadable Dag; `example_task_group` stays a hidden-only file and
# `no_such_file_f6.py` / a NULL bundle are files with no registered Dag.
psql_q "
  update dag set relative_fileloc='canary.py', bundle_name='dags-folder'
   where dag_id='example_display_name';

  insert into import_error (id, \"timestamp\", filename, source_reference, bundle_name, stacktrace) values
    (995201, '2026-11-19T00:00:10Z', 'canary.py', null, 'dags-folder', 'f6_import_canary_stack'),
    (995202, '2026-11-19T00:00:11Z', 'example_task_group.py', null, 'example_dags', 'f6_import_hidden_stack'),
    (995203, '2026-11-19T00:00:12Z', 'no_such_file_f6.py', null, 'dags-folder', 'f6_import_nodag_stack'),
    (995204, '2026-11-19T00:00:13Z', 'canary.py', null, null, 'f6_import_null_bundle_stack')
  on conflict (id) do nothing;

  insert into log (id, dttm, dag_id, task_id, map_index, event, logical_date, run_id, owner,
                   owner_display_name, extra, try_number, task_instance_id, team_name) values
    (995301, '2026-11-19T00:00:20Z', 'canary', 'bash', -1, 'f6_log_canary',
     '2026-11-19T00:00:00Z', 'f8_run_1', 'f6', 'F6 User', '{\"f6\":\"canary\"}', 1,
     'f8000000-0000-4000-8000-000000000001', null),
    (995302, '2026-11-19T00:00:21Z', 'example_task_group', 'bash', -1, 'f6_log_hidden',
     '2026-11-19T00:00:00Z', 'f8_run_1', 'f6', 'F6 User', '{\"f6\":\"hidden\"}', 1,
     'f8000000-0000-4000-8000-000000000002', null),
    (995303, '2026-11-19T00:00:22Z', null, null, null, 'f6_log_nondag',
     null, null, 'f6', 'F6 User', '{\"f6\":\"nondag\"}', null, null, null),
    (995304, null, 'example_task_group', 'bash', -1, 'f6_log_hidden_null_dttm',
     '2026-11-19T00:00:00Z', 'f8_run_1', 'f6', 'F6 User', '{\"f6\":\"hidden_null\"}', 1, null, null),
    (995305, null, 'canary', 'bash', -1, 'f6_log_canary_null_dttm',
     '2026-11-19T00:00:00Z', 'f8_run_1', 'f6', 'F6 User', '{\"f6\":\"canary_null\"}', 1, null, null),
    (995306, null, null, null, null, 'f6_log_nondag_null_dttm',
     null, null, 'f6', 'F6 User', '{\"f6\":\"nondag_null\"}', null, null, null),
    (995307, '2026-11-19T00:00:23Z', 'canary', 'bash', -1, 'f6_log_canary2',
     '2026-11-19T00:00:00Z', 'f8_run_1', 'f6', 'F6 User', '{\"f6\":\"canary2\"}', 1,
     'f8000000-0000-4000-8000-000000000001', null)
  on conflict (id) do nothing;

  insert into xcom_v2 (id, task_instance_id, key, value, \"timestamp\", dag_result, mapped_length) values
    ('f6000000-0000-4000-8000-000000000001', 'f8000000-0000-4000-8000-000000000001',
     'f6_xcom_canary_a', '\"a\"', '2026-11-19T00:00:30Z', false, null),
    ('f6000000-0000-4000-8000-000000000002', 'f8000000-0000-4000-8000-000000000002',
     'f6_xcom_hidden', '\"b\"', '2026-11-19T00:00:31Z', false, null),
    ('f6000000-0000-4000-8000-000000000003', 'f8000000-0000-4000-8000-000000000001',
     'f6_xcom_canary_b', '\"c\"', '2026-11-19T00:00:32Z', false, null)
  on conflict (id) do nothing;

  insert into hitl_detail (ti_id, options, subject, body, defaults, multiple, params, assignees,
                           created_at, responded_at, responded_by, chosen_options, params_input) values
    ('f8000000-0000-4000-8000-000000000001', '[\"Approve\"]', 'f6_hitl_canary', 'canary body',
     null, false, '{}', '[]', '2026-11-19T00:01:00Z', null, null, null, '{}'),
    ('f8000000-0000-4000-8000-000000000002', '[\"Approve\"]', 'f6_hitl_hidden', 'hidden body',
     null, false, '{}', '[]', '2026-11-19T00:01:01Z', null, null, null, '{}')
  on conflict (ti_id) do nothing;

  insert into asset (id, name, uri, \"group\", extra, created_at, updated_at) values
    (995001, 'f6_canary_asset', 's3://f6/canary', 'f6', '{}', '2026-11-19T00:00:00Z', '2026-11-19T00:00:00Z'),
    (995002, 'f6_other_asset', 's3://f6/other', 'f6', '{}', '2026-11-19T00:00:00Z', '2026-11-19T00:00:00Z'),
    (995003, 'f6_shared_asset', 's3://f6/shared', 'f6', '{}', '2026-11-19T00:00:00Z', '2026-11-19T00:00:00Z')
  on conflict (id) do nothing;
  insert into asset_active (name, uri)
    select name, uri from asset where id in (995001, 995002, 995003) on conflict do nothing;
  insert into dag_schedule_asset_reference (asset_id, dag_id, created_at, updated_at) values
    (995001, 'canary', '2026-11-19T00:00:00Z', '2026-11-19T00:00:00Z'),
    (995002, 'example_task_group', '2026-11-19T00:00:00Z', '2026-11-19T00:00:00Z'),
    (995003, 'canary', '2026-11-19T00:00:00Z', '2026-11-19T00:00:00Z'),
    (995003, 'example_task_group', '2026-11-19T00:00:00Z', '2026-11-19T00:00:00Z')
  on conflict do nothing;
  insert into task_outlet_asset_reference (asset_id, dag_id, task_id, created_at, updated_at) values
    (995001, 'canary', 'bash', '2026-11-19T00:00:00Z', '2026-11-19T00:00:00Z'),
    (995002, 'example_task_group', 'bash', '2026-11-19T00:00:00Z', '2026-11-19T00:00:00Z'),
    (995003, 'canary', 'bash', '2026-11-19T00:00:00Z', '2026-11-19T00:00:00Z'),
    (995003, 'example_task_group', 'bash', '2026-11-19T00:00:00Z', '2026-11-19T00:00:00Z')
  on conflict do nothing;
  insert into task_inlet_asset_reference (asset_id, dag_id, task_id, created_at, updated_at) values
    (995001, 'canary', 'bash', '2026-11-19T00:00:00Z', '2026-11-19T00:00:00Z'),
    (995002, 'example_task_group', 'bash', '2026-11-19T00:00:00Z', '2026-11-19T00:00:00Z')
  on conflict do nothing;

  insert into asset_event (id, asset_id, extra, source_task_id, source_dag_id, source_run_id,
                           source_task_instance_id, source_map_index, \"timestamp\", partition_key) values
    (995401, 995001, '{\"f6\":\"f6_evt_canary\"}', 'bash', 'canary', 'f8_run_1', null, -1,
     '2026-11-19T00:02:00Z', null),
    (995402, 995002, '{\"f6\":\"f6_evt_hidden\"}', 'bash', 'example_task_group', 'f8_run_1', null, -1,
     '2026-11-19T00:02:01Z', null),
    (995403, 995003, '{\"f6\":\"f6_evt_nondag\"}', null, null, null, null, -1,
     '2026-11-19T00:02:02Z', null),
    (995404, 999999, '{\"f6\":\"f6_evt_deleted_asset\"}', null, null, null, null, -1,
     '2026-11-19T00:02:03Z', null),
    (995405, 995003, '{\"f6\":\"f6_evt_shared_canary\"}', 'bash', 'canary', 'f8_run_1', null, -1,
     '2026-11-19T00:02:04Z', null),
    (995406, 995003, '{\"f6\":\"f6_evt_shared_hidden\"}', 'bash', 'example_task_group', 'f8_run_1',
     null, -1, '2026-11-19T00:02:05Z', null)
  on conflict (id) do nothing;
  insert into dagrun_asset_event (dag_run_id, event_id)
    select dr.id, e.id
      from dag_run dr
      join asset_event e on e.id in (995401, 995402, 995403, 995406)
     where (dr.dag_id='canary' and dr.run_id='f8_run_1' and e.id in (995401, 995403, 995406))
        or (dr.dag_id='example_task_group' and dr.run_id='f8_run_1' and e.id in (995401, 995402, 995406))
  on conflict do nothing;" >/dev/null

ACTIVE_ASSETS="$(psql_q "select count(*) from asset_active")"
EVENT_LOGS_F8="$(psql_q "select count(*) from log where dttm is not null and owner='f6' and dag_id='canary'")"
EVENT_LOGS_ALL="$(psql_q "select count(*) from log where dttm is not null and owner='f6' and (dag_id='canary' or dag_id is null)")"
EVENT_LOGS_ADMIN="$(psql_q "select count(*) from log where dttm is not null and owner='f6'")"

F6_JSON="/tmp/permissions-f6-$$.json"
F6_OUT="/tmp/permissions-f6-$$.txt"
: > "$F6_OUT"
f6_get_check() {
  local who="$1" token="$2" path="$3" forbidden="${4:-}" total="${5:-}"
  local rows_key="${6:-}" rows="${7:-}" required="${8:-}"
  printf '### %s %s\n' "$who" "$path"
  local code
  code=$(curl -sS -o "$F6_JSON" -w '%{http_code}' \
    -H "Authorization: Bearer $token" "$BASE$path")
  printf 'status=%s\n' "$code"
  cat "$F6_JSON"
  echo
  python3 - "$F6_JSON" "$code" "$forbidden" "$total" "$rows_key" "$rows" "$required" <<'PY'
import json, sys
path, code, forbidden, total, rows_key, rows, required = sys.argv[1:8]
raw = open(path).read()
for bad in filter(None, forbidden.split('|')):
    assert bad not in raw, f"leaked {bad!r} in {raw[:600]}"
for good in filter(None, required.split('|')):
    assert good in raw, f"missing {good!r} in {raw[:600]}"
if total:
    body = json.loads(raw)
    assert str(body.get("total_entries")) == total, (body.get("total_entries"), total)
    if rows_key:
        assert len(body.get(rows_key, [])) == int(rows), (len(body.get(rows_key, [])), rows)
PY
}

{
  # dagStats: readable DagRun filter, dag_ids intersection, empty-Dag reader refused.
  f6_get_check f8 "$F8_TOKEN" '/api/v2/dagStats' 'example_task_group' 1 dags 1 canary
  f6_get_check f8 "$F8_TOKEN" '/api/v2/dagStats?dag_ids=example_task_group' 'example_task_group' 0 dags 0
  f6_get_check f8 "$F8_TOKEN" '/api/v2/dagStats?dag_ids=canary&dag_ids=example_task_group' 'example_task_group' 1 dags 1 canary
  f6_get_check nodag "$F6_NODAG_TOKEN" '/api/v2/dagStats'
  f6_get_check admin "$F6_ADMIN_TOKEN" '/api/v2/dagStats' '' 2 dags 2 'canary|example_task_group'

  # XCom list: wildcard readable filter before count/order/pagination, direct other-Dag 403.
  f6_get_check f8 "$F8_TOKEN" '/api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries?limit=100' \
    'f6_xcom_hidden|example_task_group' 2 xcom_entries 2 'f6_xcom_canary_a|f6_xcom_canary_b'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries?limit=1&offset=1' \
    'f6_xcom_hidden|example_task_group' 2 xcom_entries 1
  f6_get_check f8 "$F8_TOKEN" '/api/v2/dags/canary/dagRuns/f8_run_1/taskInstances/bash/xcomEntries?limit=100' \
    'f6_xcom_hidden|example_task_group' 2 xcom_entries 2 'f6_xcom_canary_a'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/dags/example_task_group/dagRuns/f8_run_1/taskInstances/bash/xcomEntries?limit=100' \
    'f6_xcom_canary_a|f6_xcom_hidden'
  f6_get_check nodag "$F6_NODAG_TOKEN" '/api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries?limit=100'
  f6_get_check admin "$F6_ADMIN_TOKEN" '/api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries?limit=100' \
    '' 3 xcom_entries 3 'f6_xcom_hidden|f6_xcom_canary_a|f6_xcom_canary_b'

  # HITL list: wildcard readable-TI filter; direct hidden Dag 403; empty page keeps total.
  f6_get_check f8 "$F8_TOKEN" '/api/v2/dags/~/dagRuns/~/hitlDetails?limit=100' \
    'f6_hitl_hidden|example_task_group' 1 hitl_details 1 f6_hitl_canary
  f6_get_check f8 "$F8_TOKEN" '/api/v2/dags/~/dagRuns/~/hitlDetails?limit=1&offset=1' \
    'f6_hitl_hidden|example_task_group' 1 hitl_details 0
  f6_get_check f8 "$F8_TOKEN" '/api/v2/dags/canary/dagRuns/f8_run_1/hitlDetails?limit=100' \
    'f6_hitl_hidden|example_task_group' 1 hitl_details 1 f6_hitl_canary
  f6_get_check f8 "$F8_TOKEN" '/api/v2/dags/example_task_group/dagRuns/f8_run_1/hitlDetails?limit=100' \
    'f6_hitl_canary|f6_hitl_hidden'
  f6_get_check nodag "$F6_NODAG_TOKEN" '/api/v2/dags/~/dagRuns/~/hitlDetails?limit=100'
  f6_get_check admin "$F6_ADMIN_TOKEN" '/api/v2/dags/~/dagRuns/~/hitlDetails?limit=100' \
    '' 2 hitl_details 2 'f6_hitl_canary|f6_hitl_hidden'

  # Import errors list: file's readable Dags, All Import Errors for files without a Dag,
  # stacktrace redaction against the COMPLETE file Dag set, pagination/order after scoping.
  f6_get_check f8 "$F8_TOKEN" '/api/v2/importErrors?limit=100' \
    'f6_import_canary_stack|f6_import_hidden_stack|f6_import_nodag_stack|f6_import_null_bundle_stack|example_task_group.py' \
    1 import_errors 1 'REDACTED - you do not have read permission on all Dags in the file'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/importErrors?limit=1&offset=1&order_by=id' \
    'f6_import_canary_stack|f6_import_hidden_stack|f6_import_nodag_stack|f6_import_null_bundle_stack' \
    1 import_errors 0
  f6_get_check all "$F6_ALL_TOKEN" '/api/v2/importErrors?limit=2&offset=1&order_by=id' \
    'f6_import_canary_stack|f6_import_hidden_stack|example_task_group.py' \
    3 import_errors 2 'f6_import_nodag_stack'
  f6_get_check nodag "$F6_NODAG_TOKEN" '/api/v2/importErrors?limit=100' \
    'f6_import_canary_stack|f6_import_hidden_stack|f6_import_nodag_stack|f6_import_null_bundle_stack' \
    0 import_errors 0
  f6_get_check admin "$F6_ADMIN_TOKEN" '/api/v2/importErrors?limit=100' \
    '' 4 import_errors 4 \
    'f6_import_canary_stack|f6_import_hidden_stack|f6_import_nodag_stack|f6_import_null_bundle_stack'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/importErrors/995201' \
    'f6_import_canary_stack' '' '' '' 'REDACTED - you do not have read permission on all Dags in the file'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/importErrors/995202' 'f6_import_hidden_stack'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/importErrors/995203' 'f6_import_nodag_stack'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/importErrors/995204' 'f6_import_null_bundle_stack'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/importErrors/999999'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/importErrors/x'
  f6_get_check all "$F6_ALL_TOKEN" '/api/v2/importErrors/995203' 'f6_import_hidden_stack' '' '' '' f6_import_nodag_stack
  f6_get_check all "$F6_ALL_TOKEN" '/api/v2/importErrors/995204' 'f6_import_hidden_stack' '' '' '' f6_import_null_bundle_stack
  f6_get_check all "$F6_ALL_TOKEN" '/api/v2/importErrors/995201' \
    'f6_import_canary_stack' '' '' '' 'REDACTED - you do not have read permission on all Dags in the file'
  f6_get_check all "$F6_ALL_TOKEN" '/api/v2/importErrors/995202' 'f6_import_hidden_stack'
  f6_get_check nodag "$F6_NODAG_TOKEN" '/api/v2/importErrors/999999'
  f6_get_check nodag "$F6_NODAG_TOKEN" '/api/v2/importErrors/995201' 'f6_import_canary_stack'
  f6_get_check admin "$F6_ADMIN_TOKEN" '/api/v2/importErrors/995201' '' '' '' '' f6_import_canary_stack
  f6_get_check admin "$F6_ADMIN_TOKEN" '/api/v2/importErrors/995202' '' '' '' '' f6_import_hidden_stack

  # Event logs list: readable Dags + All Audit Logs for NULL-dag rows, query dag_id auth
  # before query validation, cursor/offset totals after scoping.
  f6_get_check f8 "$F8_TOKEN" '/api/v2/eventLogs?owner=f6&limit=100&order_by=id' \
    'f6_log_hidden|f6_log_nondag|example_task_group' "$EVENT_LOGS_F8" event_logs "$EVENT_LOGS_F8" f6_log_canary
  f6_get_check f8 "$F8_TOKEN" '/api/v2/eventLogs?owner=f6&limit=1&offset=1&order_by=id' \
    'f6_log_hidden|f6_log_nondag|example_task_group' "$EVENT_LOGS_F8" event_logs 1
  f6_get_check f8 "$F8_TOKEN" '/api/v2/eventLogs?owner=f6&dag_id=canary&limit=100&order_by=id' \
    'f6_log_hidden|f6_log_nondag|example_task_group' "$EVENT_LOGS_F8" event_logs "$EVENT_LOGS_F8"
  f6_get_check f8 "$F8_TOKEN" '/api/v2/eventLogs?dag_id=example_task_group&limit=100'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/eventLogs?dag_id=missing&limit=100'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/eventLogs?owner=f6&cursor=&limit=1&offset=1&order_by=id' \
    'f6_log_hidden|f6_log_nondag|example_task_group' "$EVENT_LOGS_F8" event_logs 1
  f6_get_check all "$F6_ALL_TOKEN" '/api/v2/eventLogs?owner=f6&limit=100&order_by=id' \
    'f6_log_hidden|example_task_group' "$EVENT_LOGS_ALL" event_logs "$EVENT_LOGS_ALL" 'f6_log_canary|f6_log_nondag'
  f6_get_check all "$F6_ALL_TOKEN" '/api/v2/eventLogs?owner=f6&limit=1&offset=1&order_by=id' \
    'f6_log_hidden|example_task_group' "$EVENT_LOGS_ALL" event_logs 1
  f6_get_check all "$F6_ALL_TOKEN" '/api/v2/eventLogs?dag_id=example_task_group&limit=100'
  f6_get_check nodag "$F6_NODAG_TOKEN" '/api/v2/eventLogs?limit=100'
  f6_get_check nodag "$F6_NODAG_TOKEN" '/api/v2/eventLogs?dag_id=canary&limit=100'
  f6_get_check nodag "$F6_NODAG_TOKEN" '/api/v2/eventLogs?limit=-1'
  f6_get_check admin "$F6_ADMIN_TOKEN" '/api/v2/eventLogs?owner=f6&limit=100&order_by=id' \
    '' "$EVENT_LOGS_ADMIN" event_logs "$EVENT_LOGS_ADMIN" \
    'f6_log_canary|f6_log_hidden|f6_log_nondag'

  # Event logs item: row-based auth (non-Dag rows All Audit Logs, Dag rows readable Dag,
  # missing rows list-Dag/query-Dag auth before 404; raw row before dttm filter; 400 bad id).
  f6_get_check f8 "$F8_TOKEN" '/api/v2/eventLogs/995301' \
    'f6_log_hidden|example_task_group' '' '' '' f6_log_canary
  f6_get_check f8 "$F8_TOKEN" '/api/v2/eventLogs/995302' 'f6_log_hidden'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/eventLogs/995303' 'f6_log_nondag'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/eventLogs/995304' 'f6_log_hidden'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/eventLogs/995305' 'f6_log_canary'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/eventLogs/995306' 'f6_log_nondag'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/eventLogs/999999'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/eventLogs/999999?dag_id=example_task_group'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/eventLogs/999999?dag_id=canary'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/eventLogs/999999?dag_id=~'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/eventLogs/x'
  f6_get_check all "$F6_ALL_TOKEN" '/api/v2/eventLogs/995303' \
    'f6_log_hidden|example_task_group' '' '' '' f6_log_nondag
  f6_get_check all "$F6_ALL_TOKEN" '/api/v2/eventLogs/995302' 'f6_log_hidden'
  f6_get_check all "$F6_ALL_TOKEN" '/api/v2/eventLogs/995306' 'f6_log_nondag'
  f6_get_check nodag "$F6_NODAG_TOKEN" '/api/v2/eventLogs/995301' 'f6_log_canary'
  f6_get_check nodag "$F6_NODAG_TOKEN" '/api/v2/eventLogs/995303' 'f6_log_nondag'
  f6_get_check nodag "$F6_NODAG_TOKEN" '/api/v2/eventLogs/999999'
  f6_get_check nodag "$F6_NODAG_TOKEN" '/api/v2/eventLogs/999999?dag_id=canary'
  f6_get_check nodag "$F6_NODAG_TOKEN" '/api/v2/eventLogs/x'
  f6_get_check admin "$F6_ADMIN_TOKEN" '/api/v2/eventLogs/995303' \
    '' '' '' '' f6_log_nondag
  f6_get_check admin "$F6_ADMIN_TOKEN" '/api/v2/eventLogs/995302' \
    '' '' '' '' f6_log_hidden
  f6_get_check admin "$F6_ADMIN_TOKEN" '/api/v2/eventLogs/995304'

  # Assets list: all assets stay visible (3.4.1 has no per-asset grant), nested Dag/task refs
  # are narrowed; an empty readable set strips every nested reference.
  f6_get_check f8 "$F8_TOKEN" '/api/v2/assets?limit=100' \
    'example_task_group' "$ACTIVE_ASSETS" assets "$ACTIVE_ASSETS" 'f6_canary_asset|f6_shared_asset'
  f6_get_check nodag "$F6_NODAG_TOKEN" '/api/v2/assets?limit=100' \
    'example_task_group|"dag_id"' "$ACTIVE_ASSETS" assets "$ACTIVE_ASSETS" 'f6_canary_asset'
  f6_get_check admin "$F6_ADMIN_TOKEN" '/api/v2/assets?dag_ids=example_task_group&limit=100' \
    '' 2 assets 2 'example_task_group|f6_other_asset|f6_shared_asset'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/assets/995002' 'example_task_group' '' '' '' f6_other_asset
  f6_get_check nodag "$F6_NODAG_TOKEN" '/api/v2/assets/995002' \
    'example_task_group|"dag_id"' '' '' '' f6_other_asset
  f6_get_check admin "$F6_ADMIN_TOKEN" '/api/v2/assets/995002' '' '' '' '' 'example_task_group|f6_other_asset'

  # Asset events list: readable source Dag or NULL source; deleted-asset events stay visible;
  # all filters and pagination apply before limit/offset.
  f6_get_check f8 "$F8_TOKEN" '/api/v2/assets/events?limit=100' \
    'f6_evt_hidden|f6_evt_shared_hidden|example_task_group' 4 asset_events 4 \
    'f6_evt_canary|f6_evt_nondag|f6_evt_deleted_asset|f6_evt_shared_canary'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/assets/events?limit=2&offset=1' \
    'f6_evt_hidden|f6_evt_shared_hidden|example_task_group' 4 asset_events 2
  f6_get_check f8 "$F8_TOKEN" '/api/v2/assets/events?source_dag_id=example_task_group&limit=100' \
    'f6_evt_hidden|f6_evt_shared_hidden|example_task_group|f6_evt_canary' 0 asset_events 0
  f6_get_check f8 "$F8_TOKEN" '/api/v2/assets/events?source_dag_id=canary&limit=100' \
    'f6_evt_hidden|f6_evt_shared_hidden|example_task_group' 2 asset_events 2
  f6_get_check nodag "$F6_NODAG_TOKEN" '/api/v2/assets/events?limit=100' \
    'f6_evt_hidden|f6_evt_canary|f6_evt_shared|example_task_group' 2 asset_events 2 \
    'f6_evt_nondag|f6_evt_deleted_asset'
  f6_get_check admin "$F6_ADMIN_TOKEN" '/api/v2/assets/events?limit=100' \
    '' 6 asset_events 6 'f6_evt_hidden|f6_evt_shared_hidden|f6_evt_canary'
  f6_get_check admin "$F6_ADMIN_TOKEN" '/api/v2/assets/events?source_dag_id=example_task_group&limit=100' \
    '' 2 asset_events 2 'f6_evt_hidden|f6_evt_shared_hidden'

  # Upstream asset events: source-Dag filter plus created runs narrowed; hidden Dag 403 before
  # the missing-run 404.
  f6_get_check f8 "$F8_TOKEN" '/api/v2/dags/canary/dagRuns/f8_run_1/upstreamAssetEvents' \
    'f6_evt_hidden|f6_evt_shared_hidden|example_task_group' 2 asset_events 2 \
    'f6_evt_canary|f6_evt_nondag'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/dags/example_task_group/dagRuns/f8_run_1/upstreamAssetEvents' \
    'f6_evt_canary|f6_evt_hidden'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/dags/canary/dagRuns/nope/upstreamAssetEvents'
  f6_get_check f8 "$F8_TOKEN" '/api/v2/dags/example_task_group/dagRuns/nope/upstreamAssetEvents'
  f6_get_check nodag "$F6_NODAG_TOKEN" '/api/v2/dags/canary/dagRuns/f8_run_1/upstreamAssetEvents'
  f6_get_check admin "$F6_ADMIN_TOKEN" '/api/v2/dags/canary/dagRuns/f8_run_1/upstreamAssetEvents' \
    '' 3 asset_events 3 'f6_evt_canary|f6_evt_nondag|f6_evt_shared_hidden'
  f6_get_check admin "$F6_ADMIN_TOKEN" '/api/v2/dags/example_task_group/dagRuns/f8_run_1/upstreamAssetEvents' \
    '' 3 asset_events 3 'f6_evt_canary|f6_evt_hidden|f6_evt_shared_hidden'
} >> "$F6_OUT"
cat "$F6_OUT"
