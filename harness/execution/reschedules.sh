#!/usr/bin/env bash
# E15: `task-reschedules/{ti}/start_date` matches the reference (min start_date, or null).
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

BASE="${1:-http://localhost:8080}"
NATIVE="${2:-http://localhost:18093}"
REST="$(cat .dev-token)"
SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"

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
hit() { curl -sS -H "Authorization: Bearer $TOKEN" -w '\n<<%{http_code}>>\n' "$1$2"; }

sh scripts/db-reset.sh >/dev/null
pkill -f airflow-execution 2>/dev/null || true
(sh scripts/run-rust-execution.sh > /tmp/reschedules-execution.log 2>&1 &)
for _ in $(seq 1 30); do
  curl -s -o /dev/null -m 1 http://localhost:18093/execution/health && break
  sleep 1
done
cleanup() {
  pkill -f airflow-execution 2>/dev/null || true
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
}
trap cleanup EXIT

code=$(curl -sS -o /tmp/reschedules-create -w '%{http_code}' -X POST \
  -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"resched_1","logical_date":"2026-11-19T00:00:00Z"}' \
  "$BASE/api/v2/dags/canary/dagRuns")
[ "$code" = "200" ] || { echo "cannot create fixture dag run (HTTP $code): $(cat /tmp/reschedules-create)" >&2; exit 1; }
for _ in $(seq 1 60); do
  [ "$(psql_q "select count(*) from task_instance where dag_id='canary' and run_id='resched_1' and working_set")" -ge 5 ] && break
  sleep 1
done
$COMPOSE stop airflow-scheduler airflow-worker >/dev/null
TI=$(psql_q "select id from task_instance where dag_id='canary' and run_id='resched_1' and task_id='bash' and working_set")
OTHER=$(psql_q "select id from task_instance where dag_id='canary' and run_id='resched_1' and task_id='produce' and working_set")
[ -n "$TI" ] && [ -n "$OTHER" ] || { echo "fixture task instances not found (bash [$TI], produce [$OTHER])" >&2; exit 1; }
MISSING=$(uuidgen | tr 'A-Z' 'a-z')
TOKEN=$(mint "$TI")
OTHER_TOKEN=$(mint "$OTHER")
MISSING_TOKEN=$(mint "$MISSING")

psql_q "insert into task_reschedule (ti_id, start_date, end_date, duration, reschedule_date)
        values ('$TI', '2026-11-19T10:00:00Z', '2026-11-19T10:00:05Z', 5, '2026-11-19T10:01:00Z'),
               ('$TI', '2026-11-19T09:00:00Z', '2026-11-19T09:00:05Z', 5, '2026-11-19T09:01:00Z')" >/dev/null

fail=0
compare() {
  local label="$1" path="$2" token="${3:-$TOKEN}"
  local reference native
  reference=$(TOKEN="$token" hit "$BASE" "$path")
  native=$(TOKEN="$token" hit "$NATIVE" "$path")
  if [ "$reference" != "$native" ]; then
    echo "MISMATCH $label:" >&2
    echo "  reference $reference" >&2
    echo "  native    $native" >&2
    fail=1
  fi
}

compare "first reschedule" "/execution/task-reschedules/$TI/start_date?try_number=1"
compare "no reschedules" "/execution/task-reschedules/$OTHER/start_date?try_number=1" "$OTHER_TOKEN"
compare "unknown ti" "/execution/task-reschedules/$MISSING/start_date?try_number=1" "$MISSING_TOKEN"
compare "ti:self" "/execution/task-reschedules/$OTHER/start_date" 

[ "$fail" = "0" ] && echo "RESCHEDULES MATCH"
exit "$fail"
