#!/usr/bin/env bash
# FAB Dag bundles reads: `GET /api/v2/dagBundles`, detail and `/files`, plus
# `/ui/dagBundles/count`: list/filter shapes, files query handling (limit/offset only, undeclared
# keys ignored), non-null counts for an unregistered import error, 404s, Viewer denial and the
# `Dag Bundles` resource boundary for a per-Dag grant. In `--rust` mode it also proves the fresh
# FAB seed carries the permission and that an existing database is refreshed by `db migrate`.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_db() { $COMPOSE exec -T postgres psql -U airflow -d "$1" -X -q -A -t -c "$2" < /dev/null; }
psql_q() { psql_db airflow "$1"; }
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
sh scripts/run-original-cli.sh users create --username bundle_op --firstname Bundle \
  --lastname Op --email bundle-op@example.com --role Op --password bundlepw >/dev/null 2>&1
OP=$(curl -sS -X POST -H 'Content-Type: application/json' \
  -d '{"username":"bundle_op","password":"bundlepw"}' "$BASE/auth/token" \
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

# An import error in a file that never registered a Dag is listed and counted in 3.4.1, even
# though the caller may not have the ImportError view.
psql_q "insert into import_error (id, \"timestamp\", filename, source_reference, bundle_name, stacktrace)
          select (select coalesce(max(id), 0) + 1 from import_error),
                 '2026-01-15 11:00:00+00', 'unregistered_bundle_file.py', null,
                 '$BUNDLE', 'bundle import error';" >/dev/null

# A view URL, signed as the dag processor signs it and rendered with each row's version.
sign() {
  $COMPOSE exec -T airflow-dag-processor python -c "import sys; from airflow.dag_processing.bundles.manager import _sign_bundle_url; print(_sign_bundle_url(sys.argv[1], sys.argv[2]))" "$1" "$BUNDLE" < /dev/null | tail -1 | tr -d '\r'
}
SIGNED="$(sign 'https://example.com/tree/{version}/{subdir}')"
psql_q "update dag_bundle set signed_url_template='$SIGNED', template_params='{\"subdir\": \"dags\"}', version='v1'
          where name='$BUNDLE';
        update dag_version set bundle_version='v0' where dag_id='$DAG';" >/dev/null

call() {
  local label="$1" path="$2" token="${3:-$REST}"
  printf '### %s\n' "$label"
  curl -sS -o /tmp/dag-bundles-body.json -w 'status=%{http_code}\n' \
    -H "Authorization: Bearer $token" "$BASE$path"
  .venv/bin/python -m json.tool /tmp/dag-bundles-body.json 2>/dev/null |
    sed -E 's/[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z/<ts>/g; s/"last_parse_duration": [^,}]*/"last_parse_duration": <dur>/g; s/"id": "[0-9a-f-]{36}"/"id": "<id>"/g' ||
    cat /tmp/dag-bundles-body.json
  echo
}

{
  call list "/api/v2/dagBundles?limit=2"
  call list-order "/api/v2/dagBundles?limit=2&order_by=-name"
  call detail "/api/v2/dagBundles/$BUNDLE"
  call detail-op "/api/v2/dagBundles/$BUNDLE" "$OP"
  call files "/api/v2/dagBundles/$BUNDLE/files"
  call files-page "/api/v2/dagBundles/$BUNDLE/files?limit=1&offset=1"
  call files-zero "/api/v2/dagBundles/$BUNDLE/files?limit=0"
  call files-ignore-order "/api/v2/dagBundles/$BUNDLE/files?order_by=not_a_column"
  call files-ignore-unknown "/api/v2/dagBundles/$BUNDLE/files?dag_id=canary"
  call files-bad-limit "/api/v2/dagBundles/$BUNDLE/files?limit=-1"
  call files-bad-offset "/api/v2/dagBundles/$BUNDLE/files?offset=x"
  call detail-missing /api/v2/dagBundles/missing_bundle
  call files-missing /api/v2/dagBundles/missing_bundle/files
  call list-viewer "/api/v2/dagBundles" "$VIEWER"
  call detail-viewer "/api/v2/dagBundles/$BUNDLE" "$VIEWER"
  call files-viewer "/api/v2/dagBundles/$BUNDLE/files" "$VIEWER"
  call list-one-dag "/api/v2/dagBundles" "$ONE"
  call detail-one-dag "/api/v2/dagBundles/$BUNDLE" "$ONE"
  call files-one-dag "/api/v2/dagBundles/$BUNDLE/files" "$ONE"
  call versions "/api/v2/dags/$DAG/dagVersions"
  call count "/ui/dagBundles/count"
  call count-op "/ui/dagBundles/count" "$OP"
  call count-viewer "/ui/dagBundles/count" "$VIEWER"
  call count-one-dag "/ui/dagBundles/count" "$ONE"
  printf '### no-token\n'
  curl -sS -o /dev/null -w 'status=%{http_code}\n' "$BASE/api/v2/dagBundles/$BUNDLE"
  # A template with a format spec, a conversion and an index.
  SIGNED="$(sign 'https://example.com/fmt/{version:.1}/{subdir!s:>6}/{version[1]}')"
  psql_q "update dag_bundle set signed_url_template='$SIGNED' where name='$BUNDLE'" >/dev/null
  call list-format "/api/v2/dagBundles?limit=2"
  call detail-format "/api/v2/dagBundles/$BUNDLE"
  call versions-format "/api/v2/dags/$DAG/dagVersions"
} > /tmp/dag-bundles-out.txt
for url in https://example.com/tree/v1/dags https://example.com/tree/v0/dags \
    'https://example.com/fmt/v/  dags/1' 'https://example.com/fmt/v/  dags/0'; do
  grep -qF "$url" /tmp/dag-bundles-out.txt || { echo "no bundle_url $url" >&2; exit 1; }
done
if [ "$MODE" = "--rust" ]; then
  if grep -Eq '^GET (/api/v2/dagBundles|/ui/dagBundles/count|/api/v2/dags/[^ ]+/dagVersions)' "$FALLBACK_LOG"; then
    echo "dag bundles reads fell back to the original:" >&2
    cat "$FALLBACK_LOG" >&2
    exit 1
  fi
  # The fresh seed ships the Dag Bundles permission, and an existing stamped DB is refreshed.
  SCRATCH="dag_bundles_seed_$$"
  $COMPOSE exec -T postgres psql -U airflow -d postgres -X -q -v ON_ERROR_STOP=1 \
    -c "create database $SCRATCH owner airflow" >/dev/null
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg://airflow:airflow@localhost:15432/$SCRATCH" \
    sh scripts/run-rust-cli.sh db migrate >/dev/null
  fresh="$(psql_db "$SCRATCH" "select (select count(*) from ab_view_menu where name='Dag Bundles')
    || '|' || (select count(*) from ab_permission_view pv join ab_view_menu vm on vm.id=pv.view_menu_id
               where vm.name='Dag Bundles')
    || '|' || (select count(*) from ab_permission_view_role pvr
               join ab_permission_view pv on pv.id=pvr.permission_view_id
               join ab_view_menu vm on vm.id=pv.view_menu_id where vm.name='Dag Bundles')")"
  $COMPOSE exec -T postgres psql -U airflow -d postgres -X -q -v ON_ERROR_STOP=1 \
    -c "drop database $SCRATCH" >/dev/null
  psql_q "delete from ab_permission_view_role pvr using ab_permission_view pv, ab_view_menu vm
            where pvr.permission_view_id=pv.id and pv.view_menu_id=vm.id and vm.name='Dag Bundles';
          delete from ab_permission_view pv using ab_view_menu vm
            where pv.view_menu_id=vm.id and vm.name='Dag Bundles';
          delete from ab_view_menu where name='Dag Bundles';" >/dev/null
  sh scripts/run-rust-cli.sh db migrate >/dev/null
  refreshed="$(psql_q "select (select count(*) from ab_view_menu where name='Dag Bundles')
    || '|' || (select count(*) from ab_permission_view pv join ab_view_menu vm on vm.id=pv.view_menu_id
               where vm.name='Dag Bundles')
    || '|' || (select count(*) from ab_permission_view_role pvr
               join ab_permission_view pv on pv.id=pvr.permission_view_id
               join ab_view_menu vm on vm.id=pv.view_menu_id where vm.name='Dag Bundles')")"
  if [ "$fresh" != "1|2|4" ] || [ "$refreshed" != "1|2|4" ]; then
    echo "dag bundles permission seed/refresh: fresh=$fresh refreshed=$refreshed" >&2
    exit 1
  fi
fi
cat /tmp/dag-bundles-out.txt
