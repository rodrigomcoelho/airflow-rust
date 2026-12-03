#!/usr/bin/env bash
# E13: `dag-runs/count` and `dag-runs/previous` match the reference.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

BASE="${1:-http://localhost:8080}"
NATIVE="${2:-http://localhost:18093}"
REST="$(cat rust/.dev-token)"
SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
COMPOSE="docker compose -p airflow-original -f docker-compose.yaml -f compose.harness.yaml"

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
mint() {
  local sub="$1" now exp header payload sig
  now=$(date +%s)
  exp=$((now + 3600))
  header=$(printf '{"alg":"HS512","kid":"not-used","typ":"JWT"}' | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  payload=$(printf '{"sub":"%s","scope":"execution","jti":"%s","iss":"airflow","aud":"urn:airflow.apache.org:task","nbf":%s,"exp":%s,"iat":%s}' \
    "$sub" "$(uuidgen | tr -d '-')" "$now" "$exp" "$now" | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  sig=$(printf '%s.%s' "$header" "$payload" | openssl dgst -sha512 -hmac "$SECRET" -binary | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  printf '%s.%s.%s' "$header" "$payload" "$sig"
}
quote() { python3 -c "import urllib.parse,sys;print(urllib.parse.quote(sys.argv[1], safe=''))" "$1"; }
hit() { curl -sS -H "Authorization: Bearer $TOKEN" -w '\n<<%{http_code}>>\n' "$1$2"; }

sh scripts/db-reset.sh >/dev/null
pkill -f airflow-execution 2>/dev/null || true
(sh scripts/run-rust-execution.sh > /tmp/dag-runs-execution.log 2>&1 &)
for _ in $(seq 1 30); do
  curl -s -o /dev/null -m 1 http://localhost:18093/execution/health && break
  sleep 1
done
cleanup() {
  pkill -f airflow-execution 2>/dev/null || true
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
}
trap cleanup EXIT

for run in run_a:2026-11-18T00:00:00Z run_b:2026-11-19T00:00:00Z; do
  id="${run%%:*}" date="${run#*:}"
  curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$id\",\"logical_date\":\"$date\"}" "$BASE/api/v2/dags/canary/dagRuns"
done
$COMPOSE stop airflow-scheduler airflow-worker >/dev/null
psql_q "update dag_run set state='success' where dag_id='canary' and run_id='run_a';
        update dag_run set state='running' where dag_id='canary' and run_id='run_b'" >/dev/null

TOKEN=$(mint "$(uuidgen | tr 'A-Z' 'a-z')")
fail=0
compare() {
  local label="$1" path="$2"
  local reference native
  reference=$(hit "$BASE" "$path")
  native=$(hit "$NATIVE" "$path")
  if [ "$reference" != "$native" ]; then
    echo "MISMATCH $label:" >&2
    echo "  reference $reference" >&2
    echo "  native    $native" >&2
    fail=1
  fi
}

compare "count all" "/execution/dag-runs/count?dag_id=canary"
compare "count running" "/execution/dag-runs/count?dag_id=canary&states=running"
compare "count run ids" "/execution/dag-runs/count?dag_id=canary&run_ids=run_a"
compare "count logical dates" "/execution/dag-runs/count?dag_id=canary&logical_dates=$(quote 2026-11-18T00:00:00+00:00)"
compare "count unknown dag" "/execution/dag-runs/count?dag_id=nope"

LATER=$(quote 2026-11-19T12:00:00+00:00)
compare "previous" "/execution/dag-runs/previous?dag_id=canary&logical_date=$LATER"
compare "previous running" "/execution/dag-runs/previous?dag_id=canary&logical_date=$LATER&state=running"
compare "previous success" "/execution/dag-runs/previous?dag_id=canary&logical_date=$LATER&state=success"
compare "previous none" "/execution/dag-runs/previous?dag_id=canary&logical_date=$(quote 2026-11-17T00:00:00+00:00)"
compare "previous unknown dag" "/execution/dag-runs/previous?dag_id=nope&logical_date=$LATER"

status() { grep -o '<<[0-9]*>>' | tr -d '<>'; }
[ "$(hit "$BASE" "/execution/dag-runs/count" | status)" = "$(hit "$NATIVE" "/execution/dag-runs/count" | status)" ] || {
  echo "MISMATCH count missing dag_id status" >&2; fail=1; }

[ "$fail" = "0" ] && echo "DAG RUN QUERIES MATCH"
exit "$fail"
