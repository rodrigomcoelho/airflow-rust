#!/usr/bin/env bash
# Backfill reads and lifecycle: list/detail/dag_runs, pause/unpause/cancel, the 404/409/422s, the
# per-Dag authorization (Viewer) and the audit rows (written before the access check).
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
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/backfills-front.log 2>&1 &)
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

sh scripts/db-reset.sh >/dev/null
for _ in $(seq 1 60); do
  [ "$(psql_q "select count(*) from dag where dag_id = 'example_bash_operator'")" = "1" ] && break
  sleep 2
done
$COMPOSE stop airflow-scheduler >/dev/null
REST="$(cat .dev-token)"
CREATE=$(curl -sS -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_id":"example_bash_operator","from_date":"2026-11-18T00:00:00Z","to_date":"2026-11-19T00:00:00Z","max_active_runs":3}' \
  "$BASE/api/v2/backfills")
ID=$(.venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["id"])' <<<"$CREATE")
[ -n "$ID" ] || { echo "the backfill was not created: $CREATE" >&2; exit 1; }

sh scripts/run-original-cli.sh users create --username bf_viewer --firstname Backfill \
  --lastname Viewer --email bf@example.com --role Viewer --password bfpw >/dev/null 2>&1
VIEWER=$(curl -sS -X POST -H 'Content-Type: application/json' \
  -d '{"username":"bf_viewer","password":"bfpw"}' "$BASE/auth/token" \
  | .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')

call() {
  local label="$1" method="$2" path="$3" token="${4:-$REST}"
  printf '### %s\n' "$label"
  curl -sS -o /tmp/backfills-body.json -w 'status=%{http_code}\n' -X "$method" \
    -H "Authorization: Bearer $token" "$BASE$path"
  sed -E 's/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/<uuid>/g;
          s/[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z/<t>/g' /tmp/backfills-body.json
  echo
}

{
  call list GET "/api/v2/backfills?dag_id=example_bash_operator"
  call list-page GET "/api/v2/backfills?dag_id=example_bash_operator&limit=1&order_by=-id"
  call detail GET "/api/v2/backfills/$ID"
  call dag-runs GET "/api/v2/backfills/$ID/dag_runs"
  call dag-runs-page GET "/api/v2/backfills/$ID/dag_runs?limit=1&offset=0&order_by=sort_ordinal"
  call dag-runs-bad-order GET "/api/v2/backfills/$ID/dag_runs?order_by=nope"
  call viewer-detail GET "/api/v2/backfills/$ID" "$VIEWER"
  call viewer-pause PUT "/api/v2/backfills/$ID/pause" "$VIEWER"
  call pause PUT "/api/v2/backfills/$ID/pause"
  call unpause PUT "/api/v2/backfills/$ID/unpause"
  call cancel PUT "/api/v2/backfills/$ID/cancel"
  call pause-completed PUT "/api/v2/backfills/$ID/pause"
  call cancel-completed PUT "/api/v2/backfills/$ID/cancel"
  call detail-missing GET "/api/v2/backfills/9999"
  call dag-runs-missing GET "/api/v2/backfills/9999/dag_runs"
  call pause-missing PUT "/api/v2/backfills/9999/pause"
  call negative GET "/api/v2/backfills/-1"
  call not-a-number GET "/api/v2/backfills/nope"
  printf '### row\n'
  psql_q "select id || '|' || is_paused || '|' || (completed_at is not null)::text
            from backfill order by id"
  printf '### audit\n'
  psql_q "select event || '|' || coalesce(dag_id, '-') || '|' || coalesce(owner, '-') || '|' || extra
            from log where event like '%backfill%' order by id"
} > /tmp/backfills-out.txt
cat /tmp/backfills-out.txt
assert_native
