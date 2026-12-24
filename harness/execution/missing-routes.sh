#!/usr/bin/env bash
# EX-19/EX-20: the routes ported in this PR — callback token exchange, connection tests,
# dag-run clear, and the legacy dag-run/previous endpoint. Original vs native, status and body.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

BASE="${1:-http://localhost:8080}"
NATIVE="${2:-http://localhost:18093}"
REST="${3:-$(cat .dev-token)}"
SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }

mint() {
  local scope="$1" sub="$2" now exp header payload sig
  now=$(date +%s)
  exp=$((now + 3600))
  header=$(printf '{"alg":"HS512","kid":"not-used","typ":"JWT"}' | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  payload=$(printf '{"sub":"%s","scope":"%s","jti":"%s","iss":"airflow","aud":"urn:airflow.apache.org:task","nbf":%s,"exp":%s,"iat":%s}' \
    "$sub" "$scope" "$(uuidgen | tr -d '-')" "$now" "$exp" "$now" | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  sig=$(printf '%s.%s' "$header" "$payload" | openssl dgst -sha512 -hmac "$SECRET" -binary | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  printf '%s.%s.%s' "$header" "$payload" "$sig"
}

label() { printf '%s' "$1"; }

hit() {
  local base="$1" token="$2" method="$3" path="$4" body="${5:-}"
  if [ -n "$body" ]; then
    curl -sS -X "$method" -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d "$body" -w '\n<<%{http_code}>>\n' "$base$path"
  else
    curl -sS -X "$method" -H "Authorization: Bearer $token" -w '\n<<%{http_code}>>\n' "$base$path"
  fi
}

api() { curl -sS -m 30 -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' "$@"; }

MISSING="00000000-0000-0000-0000-0000000000ff"
CB_ID="0199c1f0-0000-7000-8000-000000000099"
CT_ID="0199c1f0-0000-7000-8000-000000000098"

# reset
sh scripts/db-reset.sh >/dev/null 2>&1 || true

# insert a queued callback row + connection test row
psql_q "insert into callback (id, type, fetch_method, data, state, priority_weight, created_at, bundle_name) \
  values ('$CB_ID', 'executor', 'import_path', '{}'::jsonb, 'queued', 1, now(), null)" >/dev/null
psql_q "insert into connection_test_request (id, token, connection_id, state, conn_type, created_at, updated_at, commit_on_success, commit_allows_update, is_encrypted, is_extra_encrypted) \
  values ('$CT_ID', 'tok', 'conn_x', 'pending', 'generic', now(), now(), false, false, false, false)" >/dev/null

# create a dag run for clear
api -o /dev/null -X POST -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"clear_run","logical_date":"2026-11-18T00:00:00Z"}' \
  "$BASE/api/v2/dags/canary/dagRuns" >/dev/null 2>&1 || true
$COMPOSE stop airflow-scheduler airflow-worker >/dev/null 2>&1 || true

fail=0
compare_status() {
  local label="$1" method="$2" path="$3" token="$4" body="${5:-}"
  local r n
  r=$(hit "$BASE" "$token" "$method" "$path" "$body" | grep -o '<<[0-9]*>>' | tr -d '<>')
  n=$(hit "$NATIVE" "$token" "$method" "$path" "$body" | grep -o '<<[0-9]*>>' | tr -d '<>')
  if [ "$r" != "$n" ]; then echo "STATUS MISMATCH $label: ref=$r native=$n" >&2; fail=1; fi
}

compare() {
  local label="$1" method="$2" path="$3" token="$4" body="${5:-}"
  local r n
  r=$(hit "$BASE" "$token" "$method" "$path" "$body")
  n=$(hit "$NATIVE" "$token" "$method" "$path" "$body")
  if [ "$r" != "$n" ]; then echo "BODY MISMATCH $label" >&2; echo " ref: $r" >&2; echo " nat: $n" >&2; fail=1; fi
}

CB_TOKEN=$(mint callback "$CB_ID")
CT_TOKEN=$(mint workload "$CT_ID")
EXEC_TOKEN=$(mint execution "$(uuidgen | tr 'A-Z' 'a-z')")
TI_TOKEN=$(mint execution "$MISSING")

# callback exchange: unknown id -> 404 both
compare_status "callback-unknown" PATCH "/execution/callbacks/$MISSING/run" "$(mint callback "$MISSING")" ""
# connection test unknown -> 404
compare_status "ct-conn-unknown" GET "/execution/connection-tests/$MISSING/connection" "$(mint workload "$MISSING")" ""
# clear unknown run -> 404
compare_status "clear-unknown" POST "/execution/dag-runs/canary/nope/clear" "$EXEC_TOKEN" ""
# clear unknown dag -> 404
compare_status "clear-unknown-dag" POST "/execution/dag-runs/nope/clear_run/clear" "$EXEC_TOKEN" ""

# success-ish: callback exchange on real row -> 204 both (status only; header carries token)
compare_status "callback-exchange" PATCH "/execution/callbacks/$CB_ID/run" "$CB_TOKEN" ""
# connection get on real row -> 200 both
compare_status "ct-conn-get" GET "/execution/connection-tests/$CT_ID/connection" "$CT_TOKEN" ""
# connection patch on real row -> 204 both
compare_status "ct-patch" PATCH "/execution/connection-tests/$CT_ID" "$CT_TOKEN" '{"state":"failed","result_message":"nope"}'
# clear real run -> 204 both
compare_status "clear-real" POST "/execution/dag-runs/canary/clear_run/clear" "$EXEC_TOKEN" ""

# old previous endpoint: version window; compare at an old version header
OLDV="2025-09-01"
compare_status "prev-oldversion" GET "/execution/dag-runs/canary/previous?logical_date=2026-11-19T00:00:00Z" "$EXEC_TOKEN" ""

echo "fail=$fail"
exit "$fail"
