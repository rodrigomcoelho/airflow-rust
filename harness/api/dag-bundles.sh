#!/usr/bin/env bash
# Default FAB `GET /api/v2/dagBundles/{bundle_name}` and `/files`: response shapes, files query
# handling (limit/offset only, undeclared keys ignored), 404s, Viewer denial and per-Dag visibility.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
BASE="http://localhost:8080"
FALLBACK_LOG="/tmp/dag-bundles-fallback.log"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/dag-bundles-front.log 2>&1 &)
  for _ in $(seq 1 90); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 2
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
  BASE="http://localhost:18080"
fi
cleanup() { kill_own target/debug/run-original-stack; }
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
REST="$(cat .dev-token)"
BUNDLE="$(psql_q "select name from dag_bundle where name='example_dags'")"
[ -n "$BUNDLE" ] || BUNDLE="$(psql_q "select name from dag_bundle order by name limit 1")"
[ -n "$BUNDLE" ] || { echo "the seed has no dag bundle" >&2; exit 1; }
DAG="$(psql_q "select dag_id from dag where bundle_name='$BUNDLE' and is_stale=false order by dag_id limit 1")"
[ -n "$DAG" ] || { echo "the bundle has no live dag" >&2; exit 1; }

sh scripts/run-original-cli.sh users create --username bundle_viewer --firstname Bundle \
  --lastname Viewer --email bundle@example.com --role Viewer --password bundlepw >/dev/null 2>&1
VIEWER=$(curl -sS -X POST -H 'Content-Type: application/json' \
  -d '{"username":"bundle_viewer","password":"bundlepw"}' "$BASE/auth/token" \
  | .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')

# A reader whose only grant is one Dag in the bundle: the bundle stays visible and narrows to it.
sh scripts/run-original-cli.sh users create --username bundle_one --firstname Bundle \
  --lastname One --email bundle-one@example.com --role Viewer --password bundlepw >/dev/null 2>&1
psql_q "insert into ab_role (id, name)
          select (select coalesce(max(id), 0) + 1 from ab_role), 'bundle_one_dag';
        delete from ab_user_role where user_id=(select id from ab_user where username='bundle_one');
        insert into ab_user_role (id, user_id, role_id)
          select (select coalesce(max(id), 0) + 1 from ab_user_role), u.id, r.id
            from ab_user u, ab_role r
           where u.username='bundle_one' and r.name='bundle_one_dag';
        insert into ab_view_menu (id, name)
          select (select coalesce(max(id), 0) + 1 from ab_view_menu), 'DAG:$DAG'
           where not exists (select 1 from ab_view_menu where name='DAG:$DAG');
        insert into ab_permission_view (id, permission_id, view_menu_id)
          select (select coalesce(max(id), 0) + 1 from ab_permission_view), p.id, vm.id
            from ab_permission p, ab_view_menu vm
           where p.name='can_read' and vm.name='DAG:$DAG'
             and not exists (
               select 1 from ab_permission_view pv
                where pv.permission_id=p.id and pv.view_menu_id=vm.id
             );
        insert into ab_permission_view_role (id, permission_view_id, role_id)
          select (select coalesce(max(id), 0) + 1 from ab_permission_view_role), pv.id, r.id
            from ab_permission_view pv
            join ab_permission p on p.id=pv.permission_id and p.name='can_read'
            join ab_view_menu vm on vm.id=pv.view_menu_id and vm.name='DAG:$DAG'
            cross join ab_role r
           where r.name='bundle_one_dag'
             and not exists (
               select 1 from ab_permission_view_role pvr
                where pvr.permission_view_id=pv.id and pvr.role_id=r.id
             );" >/dev/null
ONE=$(curl -sS -X POST -H 'Content-Type: application/json' \
  -d '{"username":"bundle_one","password":"bundlepw"}' "$BASE/auth/token" \
  | .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')

call() {
  local label="$1" path="$2" token="${3:-$REST}"
  printf '### %s\n' "$label"
  curl -sS -o /tmp/dag-bundles-body.json -w 'status=%{http_code}\n' \
    -H "Authorization: Bearer $token" "$BASE$path"
  .venv/bin/python -m json.tool /tmp/dag-bundles-body.json 2>/dev/null |
    sed -E 's/[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z/<ts>/g; s/"last_parse_duration": [^,}]*/"last_parse_duration": <dur>/g' ||
    cat /tmp/dag-bundles-body.json
  echo
}

{
  call detail "/api/v2/dagBundles/$BUNDLE"
  call files "/api/v2/dagBundles/$BUNDLE/files"
  call files-page "/api/v2/dagBundles/$BUNDLE/files?limit=1&offset=1"
  call files-zero "/api/v2/dagBundles/$BUNDLE/files?limit=0"
  call files-ignore-order "/api/v2/dagBundles/$BUNDLE/files?order_by=not_a_column"
  call files-ignore-unknown "/api/v2/dagBundles/$BUNDLE/files?dag_id=canary"
  call files-bad-limit "/api/v2/dagBundles/$BUNDLE/files?limit=-1"
  call files-bad-offset "/api/v2/dagBundles/$BUNDLE/files?offset=x"
  call detail-missing /api/v2/dagBundles/missing_bundle
  call files-missing /api/v2/dagBundles/missing_bundle/files
  call detail-viewer "/api/v2/dagBundles/$BUNDLE" "$VIEWER"
  call files-viewer "/api/v2/dagBundles/$BUNDLE/files" "$VIEWER"
  call detail-one-dag "/api/v2/dagBundles/$BUNDLE" "$ONE"
  call files-one-dag "/api/v2/dagBundles/$BUNDLE/files" "$ONE"
  printf '### no-token\n'
  curl -sS -o /dev/null -w 'status=%{http_code}\n' "$BASE/api/v2/dagBundles/$BUNDLE"
} > /tmp/dag-bundles-out.txt
if [ "$MODE" = "--rust" ]; then
  if grep -Eq '^GET /api/v2/dagBundles/' "$FALLBACK_LOG"; then
    echo "dag bundles detail/files fell back to the original:" >&2
    cat "$FALLBACK_LOG" >&2
    exit 1
  fi
fi
cat /tmp/dag-bundles-out.txt
