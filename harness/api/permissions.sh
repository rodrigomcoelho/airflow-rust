#!/usr/bin/env bash
# FAB authorization: a Viewer user must read what the reference lets it read and get the same 403
# `{"detail":"Forbidden"}` on the rest. The admin/dev token is covered by the corpus.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

MODE="${1:-original}"
BASE="http://localhost:8080"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/permissions-front.log 2>&1 &)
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
             and vm.name in ('DAG:canary', 'DAG Runs', 'Task Instances')
             and not exists (select 1 from ab_permission_view pv
                              where pv.permission_id=p.id and pv.view_menu_id=vm.id);
        insert into ab_permission_view_role (id, permission_view_id, role_id)
          select (select coalesce(max(id), 0) from ab_permission_view_role) + row_number() over (order by pv.id),
                 pv.id, r.id
            from ab_permission_view pv
            join ab_permission p on p.id=pv.permission_id and p.name='can_read'
            join ab_view_menu vm on vm.id=pv.view_menu_id
            cross join ab_role r
           where vm.name in ('DAG:canary', 'DAG Runs', 'Task Instances')
             and r.name='f8_one_dag'
             and not exists (select 1 from ab_permission_view_role x
                              where x.permission_view_id=pv.id and x.role_id=r.id);" >/dev/null
F8_TOKEN=$(curl -sS -X POST -H 'Content-Type: application/json' \
  -d '{"username":"f8_reader","password":"f8pw"}' "$BASE/auth/token" \
  | .venv/bin/python -c 'import json,sys;print(json.load(sys.stdin)["access_token"])')
CANARY_RUNS="$(psql_q "select count(*) from dag_run where dag_id='canary'")"
CANARY_TIS="$(psql_q "select count(*) from task_instance where dag_id='canary' and working_set")"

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
        assert body.get("total_entries") == int(sys.argv[2]), (
            f"total_entries {body.get('total_entries')} != canary count {sys.argv[2]}")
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
