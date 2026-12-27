#!/usr/bin/env bash
# `POST /assets/{asset_id}/materialize`: the producing Dag's asset-materialization run, drain,
# the no-Dag/multi-Dag conflicts, body validation and the audit row.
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
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/materialize-front.log 2>&1 &)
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
for _ in $(seq 1 60); do
  [ "$(psql_q "select count(*) from task_outlet_asset_reference")" -gt 0 ] && break
  sleep 1
done
read -r ASSET DAG <<< "$(psql_q "select asset_id, min(dag_id) from task_outlet_asset_reference
                                 group by asset_id having count(distinct dag_id) = 1
                                 order by asset_id limit 1" | tr '|' ' ')"
MULTI=$(psql_q "select asset_id from task_outlet_asset_reference
                group by asset_id having count(distinct dag_id) > 1 order by asset_id limit 1")
[ -n "$ASSET" ] || { echo "no single-producer asset in the seed" >&2; exit 1; }

call() {
  local label="$1" path="$2" body="$3"
  local shown="${path//$ASSET/<asset>}"
  printf '### POST %s %s\n' "$shown" "$label"
  curl -sS -o /tmp/materialize-body.json -w 'status=%{http_code}\n' -X POST \
    -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' -d "$body" "$BASE$path"
  sed -E 's/[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z/<t>/g' /tmp/materialize-body.json
  echo
}

BODY1='{"dag_run_id":"mat_1","logical_date":"2026-11-19T00:00:00Z","run_after":"2026-11-19T00:00:00Z","conf":{"k":"v"},"note":"materialize"}'
BODY2='{"dag_run_id":"mat_2","logical_date":"2026-11-20T00:00:00Z","run_after":"2026-11-20T00:00:00Z","drain_dag":true}'
{
  call single "/api/v2/assets/$ASSET/materialize" "$BODY1"
  printf '### run\n'
  psql_q "select run_id || '|' || run_type || '|' || triggered_by || '|' || state || '|' ||
                 conf::text || '|' || logical_date || '|' || run_after
            from dag_run where run_id like 'mat_%' order by run_id"
  printf '### audit\n'
  psql_q "select event || '|' || coalesce(dag_id, '-') || '|' || coalesce(owner, '-') || '|' || extra
            from log where event = 'materialize_asset' order by id"
  call drain "/api/v2/assets/$ASSET/materialize" "$BODY2"
  printf '### drain\n'
  psql_q "select is_paused || '|' || is_draining from dag where dag_id = '$DAG'"
  psql_q "update dag set is_paused=false, is_draining=false where dag_id = '$DAG'" >/dev/null
  call no-asset '/api/v2/assets/999999/materialize' "$BODY1"
  if [ -n "$MULTI" ]; then
    call multi "/api/v2/assets/$MULTI/materialize" "$BODY1"
  else
    printf '### POST multi none\n'
  fi
  call no-logical-date "/api/v2/assets/$ASSET/materialize" '{"dag_run_id":"mat_3"}'
} > /tmp/materialize-out.txt
sed -e "s|/assets/$ASSET/|/assets/<asset>/|g" \
    -e "s/\"asset_id\": $ASSET/\"asset_id\": <asset>/g" /tmp/materialize-out.txt
printf 'asset=%s dag=%s multi=%s\n' '<asset>' "$DAG" "${MULTI:-none}"
assert_native
