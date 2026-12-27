#!/usr/bin/env bash
# Asset state store: list/get/put/delete, the API writer attribution, task-kind attribution with
# and without a region, the strict body, pagination and the asset/key 404s.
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
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/asset-state-store-front.log 2>&1 &)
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
  ASSET=$(psql_q "select id from asset order by id limit 1")
  [ -n "$ASSET" ] && break
  sleep 1
done
[ -n "$ASSET" ] || { echo "the seed has no asset" >&2; exit 1; }

psql_q "insert into asset_state_store (
          asset_id, key, value, updated_at, last_updated_by_kind, last_updated_by_dag_id,
          last_updated_by_run_id, last_updated_by_task_id, last_updated_by_map_index,
          last_updated_by_task_instance_id, last_updated_by_region_id,
          last_updated_by_region_index, last_updated_by_try_number)
        values ($ASSET, 'task-sentinel', '{\"by\":\"task\"}'::text, '2026-11-19T00:00:00Z',
                'task', 'canary', 'seed_1', 'bash', -1,
                '11111111-1111-1111-1111-111111111111',
                '00000000-0000-0000-0000-000000000000', -1, 2),
               ($ASSET, 'task-region', '{\"by\":\"task\",\"region\":3}'::text, '2026-11-19T00:00:01Z',
                'task', 'canary', 'seed_1', 'bash', 3,
                '22222222-2222-2222-2222-222222222222',
                '33333333-3333-3333-3333-333333333333', 3, 2)" >/dev/null

call() {
  local method="$1" path="$2" body="${3:-}"
  local shown="${path//$ASSET/<asset>}"
  printf '### %s %s %s\n' "$method" "$shown" "$body"
  if [ -n "$body" ]; then
    curl -sS -o /tmp/asset-state-store-body.json -w 'status=%{http_code}\n' -X "$method" \
      -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' -d "$body" "$BASE$path"
  else
    curl -sS -o /tmp/asset-state-store-body.json -w 'status=%{http_code}\n' -X "$method" \
      -H "Authorization: Bearer $REST" "$BASE$path"
  fi
  sed -E 's/[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z/<t>/g' /tmp/asset-state-store-body.json
  echo
}

B="/api/v2/assets/$ASSET/state-store"
{
  call GET "$B"
  call PUT "$B/k1" '{"value":{"z":1,"a":[true,null,"é"]}}'
  call GET "$B/k1"
  call GET "$B"
  call PUT "$B/bad-null" '{"value":null}'
  call PUT "$B/bad-extra" '{"value":1,"expires_at":null}'
  call PUT "$B/bad-missing" '{}'
  call PUT "$B/a/b" '{"value":"two"}'
  call GET "$B/a/b"
  call GET "$B/missing"
  call GET "$B?limit=2&offset=1"
  call GET "$B?limit=-1"
  call DELETE "$B/k1"
  call GET "$B/k1"
  call DELETE "$B/k1"
  call DELETE "$B"
  call GET "$B"
  call GET '/api/v2/assets/999999/state-store'
  call GET '/api/v2/assets/999999/state-store/k'
  call PUT '/api/v2/assets/999999/state-store/k' '{"value":1}'
  call DELETE '/api/v2/assets/999999/state-store'
  call GET '/api/v2/assets/x/state-store'
} > /tmp/asset-state-store-out.txt
cat /tmp/asset-state-store-out.txt
assert_native
