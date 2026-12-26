#!/usr/bin/env bash
# Asset/Dag queued events: GET/DELETE across asset, Dag and Dag+asset paths, `before`, permission
# pairs, readable/editable Dag filters, exact 404s and the delete audit rows.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
BASE="http://localhost:8080"
FALLBACK_LOG="/tmp/queued-events-fallback.log"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/queued-events-front.log 2>&1 &)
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
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null 2>&1
$COMPOSE stop airflow-scheduler >/dev/null 2>&1 || true
REST="$(cat .dev-token)"
ASSET="$(psql_q "select id from asset order by id limit 1")"
DAG1="$(psql_q "select dag_id from dag where is_stale=false order by dag_id limit 1")"
DAG2="$(psql_q "select dag_id from dag where is_stale=false order by dag_id offset 1 limit 1")"
[ -n "$ASSET" ] && [ -n "$DAG1" ] && [ -n "$DAG2" ] || {
  echo "the seed needs an asset and two live Dags" >&2; exit 1; }

seed_queue() {
  psql_q "delete from asset_dag_run_queue;
          insert into asset_event (id, asset_id, extra, source_task_id, source_dag_id, source_run_id,
                                   source_task_instance_id, source_map_index, timestamp, partition_key)
          values (991001, $ASSET, '{}', null, null, null, null, -1, '2026-11-19T00:00:00Z', null),
                 (991002, $ASSET, '{}', null, null, null, null, -1, '2026-11-19T00:00:01Z', null)
          on conflict (id) do nothing;
          insert into asset_dag_run_queue (asset_id, target_dag_id, asset_event_id, created_at) values
            ($ASSET, '$DAG1', 991001, '2026-11-19T00:00:00Z'),
            ($ASSET, '$DAG1', 991002, '2026-11-19T00:00:05Z'),
            ($ASSET, '$DAG2', 991001, '2026-11-19T00:00:01Z');" >/dev/null
}
seed_queue
psql_q "delete from log where event like '%queued%'" >/dev/null

make_user() {
  local username="$1" role="$2"; shift 2
  sh scripts/run-original-cli.sh users create --username "$username" --firstname Queued \
    --lastname User --email "$username@example.com" --role Viewer --password qpw >/dev/null 2>&1
  local sql="insert into ab_role (id, name)
               select (select coalesce(max(id), 0) + 1 from ab_role), '$role';
             delete from ab_user_role
              where user_id=(select id from ab_user where username='$username');
             insert into ab_user_role (id, user_id, role_id)
               select (select coalesce(max(id), 0) + 1 from ab_user_role), u.id, r.id
                 from ab_user u, ab_role r
                where u.username='$username' and r.name='$role';"
  local grant action resource
  for grant in "$@"; do
    action="${grant%%:*}"
    resource="${grant#*:}"
    sql="$sql
      insert into ab_view_menu (id, name)
        select (select coalesce(max(id), 0) + 1 from ab_view_menu), '$resource'
         where not exists (select 1 from ab_view_menu where name='$resource');
      insert into ab_permission_view (id, permission_id, view_menu_id)
        select (select coalesce(max(id), 0) + 1 from ab_permission_view), p.id, vm.id
          from ab_permission p, ab_view_menu vm
         where p.name='$action' and vm.name='$resource'
           and not exists (select 1 from ab_permission_view pv
                            where pv.permission_id=p.id and pv.view_menu_id=vm.id);
      insert into ab_permission_view_role (id, permission_view_id, role_id)
        select (select coalesce(max(id), 0) + 1 from ab_permission_view_role), pv.id, r.id
          from ab_permission_view pv
          join ab_permission p on p.id=pv.permission_id and p.name='$action'
          join ab_view_menu vm on vm.id=pv.view_menu_id and vm.name='$resource'
          cross join ab_role r
         where r.name='$role'
           and not exists (select 1 from ab_permission_view_role x
                            where x.permission_view_id=pv.id and x.role_id=r.id);"
  done
  psql_q "$sql" >/dev/null
}

login() {
  curl -sS -X POST -H 'Content-Type: application/json' \
    -d "{\"username\":\"$1\",\"password\":\"qpw\"}" "$BASE/auth/token" |
    .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["access_token"])'
}

sh scripts/run-original-cli.sh users create --username queued_viewer --firstname Queued \
  --lastname Viewer --email queued-viewer@example.com --role Viewer --password qpw >/dev/null 2>&1
make_user queued_assets queued_assets can_read:Assets
make_user queued_one queued_one_dag can_read:Assets can_delete:Assets can_read:DAG:$DAG1 can_edit:DAG:$DAG1
VIEWER="$(login queued_viewer)"
ASSETS_ONLY="$(login queued_assets)"
ONE_DAG="$(login queued_one)"

call() {
  local method="$1" path="$2" token="${3:-$REST}"
  printf '### %s %s\n' "$method" "$path"
  curl -sS -o /tmp/queued-events-body.json -w 'status=%{http_code}\n' -X "$method" \
    -H "Authorization: Bearer $token" "$BASE$path"
  .venv/bin/python -m json.tool /tmp/queued-events-body.json 2>/dev/null || cat /tmp/queued-events-body.json
  echo
}

rows() { psql_q "select target_dag_id || '|' || asset_id || '|' || asset_event_id || '|' || created_at from asset_dag_run_queue order by target_dag_id, asset_event_id"; }
audit() { psql_q "select event || '|' || coalesce(dag_id,'-') || '|' || coalesce(task_id,'-') || '|' || coalesce(owner,'-') || '|' || coalesce(extra::text,'-') from log where event like '%queued%' order by id"; }

ASSETP="/api/v2/assets/$ASSET/queuedEvents"
DAGP="/api/v2/dags/$DAG1/assets/queuedEvents"
DAG2P="/api/v2/dags/$DAG2/assets/queuedEvents"
DAGAP="/api/v2/dags/$DAG1/assets/$ASSET/queuedEvents"
MISSING_DAG="/api/v2/dags/missing_dag/assets/queuedEvents"

{
  call GET "$ASSETP"
  call GET "$ASSETP?before=2026-11-19T00:00:05Z"
  call GET "$ASSETP?before=2026-11-19T00:00:00Z"
  call GET "$DAGP"
  call GET "$DAGP?before=2026-11-19T00:00:02Z"
  call GET "$DAGAP"
  call GET "$DAGAP?before=2026-11-19T00:00:02Z"
  call GET "$DAGAP?before=2026-11-19T00:00:00Z"
  call GET "/api/v2/dags/~/assets/queuedEvents"
  call GET "/api/v2/dags/~/assets/$ASSET/queuedEvents"
  call GET "$MISSING_DAG"
  call GET "/api/v2/dags/missing_dag/assets/$ASSET/queuedEvents"
  call GET "/api/v2/dags/$DAG1/assets/x/queuedEvents"
  call GET "$DAGP?before=nope"
  call GET "$ASSETP?before=nope"
  call GET "$ASSETP" "$ASSETS_ONLY"
  call GET "$DAGP" "$ASSETS_ONLY"
  call GET "$ASSETP" "$ONE_DAG"
  call GET "$DAGP" "$ONE_DAG"
  call GET "$DAG2P" "$ONE_DAG"
  call GET "$DAGAP" "$ONE_DAG"
  call GET "/api/v2/dags/$DAG2/assets/$ASSET/queuedEvents" "$ONE_DAG"
  call GET "$ASSETP" "$VIEWER"
  call GET "$DAGP" "$VIEWER"
  printf '### no-token DELETE asset\n'
  curl -sS -o /tmp/queued-events-body.json -w 'status=%{http_code}\n' -X DELETE "$BASE$ASSETP"
  cat /tmp/queued-events-body.json; echo
  call DELETE "$ASSETP" "$VIEWER"
  call DELETE "$DAGP" "$VIEWER"
  call DELETE "$ASSETP" "$ASSETS_ONLY"
  call DELETE "$DAG2P" "$ONE_DAG"
  call DELETE "/api/v2/dags/$DAG2/assets/$ASSET/queuedEvents" "$ONE_DAG"
  printf '### audit after auth failures\n'; audit
  call DELETE "/api/v2/assets/x/queuedEvents"
  call DELETE "/api/v2/dags/$DAG1/assets/x/queuedEvents"
  call DELETE "$ASSETP?before=nope"
  call DELETE "$DAGP?before=nope"
  call DELETE "$DAGAP?before=nope"
  call DELETE "$ASSETP" "$ONE_DAG"
  call DELETE "$ASSETP" "$ONE_DAG"
  printf '### rows after restricted asset delete\n'; rows
  seed_queue
  psql_q "delete from asset_dag_run_queue where target_dag_id='$DAG2'" >/dev/null
  psql_q "insert into asset_dag_run_queue (asset_id, target_dag_id, asset_event_id, created_at) values ($ASSET, '$DAG2', 991001, '2026-11-19T00:00:01Z')" >/dev/null
  call DELETE "$DAGP" "$ONE_DAG"
  call DELETE "$DAGP" "$ONE_DAG"
  printf '### rows after restricted dag delete\n'; rows
  call DELETE "$DAGAP" "$ONE_DAG"
  seed_queue
  psql_q "delete from asset_dag_run_queue where target_dag_id='$DAG2'" >/dev/null
  psql_q "insert into asset_dag_run_queue (asset_id, target_dag_id, asset_event_id, created_at) values ($ASSET, '$DAG2', 991001, '2026-11-19T00:00:01Z')" >/dev/null
  call DELETE "$DAGAP" "$ONE_DAG"
  call DELETE "$DAGAP" "$ONE_DAG"
  printf '### rows after restricted dag+asset delete\n'; rows
  call DELETE "$ASSETP?before=2026-11-19T00:00:02Z"
  call DELETE "$ASSETP?before=2026-11-19T00:00:02Z"
  printf '### rows after admin asset delete\n'; rows
  call DELETE "$DAGP"
  call DELETE "$MISSING_DAG"
  call DELETE "/api/v2/dags/missing_dag/assets/$ASSET/queuedEvents"
  call DELETE "$DAGAP"
  call DELETE "/api/v2/assets/999999/queuedEvents"
  printf '### audit at end\n'; audit
} > /tmp/queued-events-out.txt
if [ "$MODE" = "--rust" ]; then
  if grep -q 'queuedEvents' "$FALLBACK_LOG"; then
    echo "queued events fell back to the original:" >&2
    cat "$FALLBACK_LOG" >&2
    exit 1
  fi
fi
cat /tmp/queued-events-out.txt
