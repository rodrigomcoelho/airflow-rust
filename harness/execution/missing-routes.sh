#!/usr/bin/env bash
# EX-19/EX-20: routes ported in this PR — callback token exchange, connection tests,
# dag-run clear, and the legacy dag-run/previous endpoint. Original vs native.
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

hit() {
  local base="$1" token="$2" method="$3" path="$4" body="${5:-}" ver="${6:-}"
  local args=(-sS -X "$method" -H "Authorization: Bearer $token")
  [ -n "$ver" ] && args+=(-H "Airflow-API-Version: $ver")
  if [ -n "$body" ]; then args+=(-H 'Content-Type: application/json' -d "$body"); fi
  curl "${args[@]}" -w '\n<<%{http_code}>>\n' "$base$path"
}

MISSING="00000000-0000-0000-0000-0000000000ff"
CB_ORIG="0199c1f0-0000-7000-8000-000000000091"
CB_NATIVE="0199c1f0-0000-7000-8000-000000000092"
CT_ORIG="0199c1f0-0000-7000-8000-000000000093"
CT_NATIVE="0199c1f0-0000-7000-8000-000000000094"

sh scripts/db-reset.sh >/dev/null

# seed callback + connection test rows on both sides (same ids, shared db)
psql_q "insert into callback (id, type, fetch_method, data, state, priority_weight, created_at, bundle_name) \
  values ('$CB_ORIG','executor','import_path','{}'::jsonb,'queued',1,now(),null),
         ('$CB_NATIVE','executor','import_path','{}'::jsonb,'queued',1,now(),null)" >/dev/null
psql_q "insert into connection_test_request (id, token, connection_id, state, conn_type, created_at, updated_at, commit_on_success, commit_allows_update, is_encrypted, is_extra_encrypted) \
  values ('$CT_ORIG','tok','conn_x','pending','generic',now(),now(),false,false,false,false),
         ('$CT_NATIVE','tok','conn_x','pending','generic',now(),now(),false,false,false,false)" >/dev/null

# create a dag run per side for clear
for rid in clear_orig clear_native; do
  curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$rid\",\"logical_date\":\"2026-11-18T00:00:00Z\"}" \
    "$BASE/api/v2/dags/canary/dagRuns"
done
$COMPOSE stop airflow-scheduler airflow-worker >/dev/null

fail=0
# callback exchange: separate rows per side, compare status + body + header presence
CBT_ORIG=$(mint callback "$CB_ORIG")
CBT_NATIVE=$(mint callback "$CB_NATIVE")
r=$(hit "$BASE" "$CBT_ORIG" PATCH "/execution/callbacks/$CB_ORIG/run" "")
n=$(hit "$NATIVE" "$CBT_NATIVE" PATCH "/execution/callbacks/$CB_NATIVE/run" "")
# normalize header presence (can't compare token values): compare status + body only for 204
rs=$(printf '%s' "$r" | grep -o '<<[0-9]*>>' | tr -d '<>')
ns=$(printf '%s' "$n" | grep -o '<<[0-9]*>>' | tr -d '<>')
if [ "$rs" != "$ns" ]; then echo "callback status mismatch: $rs vs $ns" >&2; fail=1; fi
# header presence
rh=$(curl -sS -o /dev/null -D - -X PATCH -H "Authorization: Bearer $CBT_ORIG" "$BASE/execution/callbacks/$CB_ORIG/run" | grep -i 'Refreshed-API-Token:' || true)
nh=$(curl -sS -o /dev/null -D - -X PATCH -H "Authorization: Bearer $CBT_NATIVE" "$NATIVE/execution/callbacks/$CB_NATIVE/run" | grep -i 'Refreshed-API-Token:' || true)
if [ -z "$rh" ] || [ -z "$nh" ]; then echo "callback missing refresh header" >&2; fail=1; fi

# connection test get: separate rows
CTT_ORIG=$(mint workload "$CT_ORIG")
CTT_NATIVE=$(mint workload "$CT_NATIVE")
r=$(hit "$BASE" "$CTT_ORIG" GET "/execution/connection-tests/$CT_ORIG/connection" "")
n=$(hit "$NATIVE" "$CTT_NATIVE" GET "/execution/connection-tests/$CT_NATIVE/connection" "")
if [ "$r" != "$n" ]; then echo "ct-get mismatch" >&2; echo " ref: $r" >&2; echo " nat: $n" >&2; fail=1; fi

# connection test patch: separate rows (reuse same ids after get? state now running; patch allowed)
r=$(hit "$BASE" "$CTT_ORIG" PATCH "/execution/connection-tests/$CT_ORIG" '{"state":"failed","result_message":"nope"}')
n=$(hit "$NATIVE" "$CTT_NATIVE" PATCH "/execution/connection-tests/$CT_NATIVE" '{"state":"failed","result_message":"nope"}')
if [ "$r" != "$n" ]; then echo "ct-patch mismatch" >&2; echo " ref: $r" >&2; echo " nat: $n" >&2; fail=1; fi

# clear: separate runs
EXEC_TOKEN=$(mint execution "$(uuidgen | tr 'A-Z' 'a-z')")
r=$(hit "$BASE" "$EXEC_TOKEN" POST "/execution/dag-runs/canary/clear_orig/clear" "")
n=$(hit "$NATIVE" "$EXEC_TOKEN" POST "/execution/dag-runs/canary/clear_native/clear" "")
rs=$(printf '%s' "$r" | grep -o '<<[0-9]*>>' | tr -d '<>')
ns=$(printf '%s' "$n" | grep -o '<<[0-9]*>>' | tr -d '<>')
if [ "$rs" != "$ns" ]; then echo "clear status mismatch: $rs vs $ns" >&2; fail=1; fi

# legacy previous: old version window
OLDV="2025-09-01"
r=$(hit "$BASE" "$EXEC_TOKEN" GET "/execution/dag-runs/canary/previous?logical_date=2026-11-19T00:00:00Z" "" "$OLDV")
n=$(hit "$NATIVE" "$EXEC_TOKEN" GET "/execution/dag-runs/canary/previous?logical_date=2026-11-19T00:00:00Z" "" "$OLDV")
if [ "$r" != "$n" ]; then echo "prev mismatch" >&2; echo " ref: $r" >&2; echo " nat: $n" >&2; fail=1; fi

# error cases (repeatable): unknown callback -> 404 both
r=$(hit "$BASE" "$(mint callback "$MISSING")" PATCH "/execution/callbacks/$MISSING/run" "")
n=$(hit "$NATIVE" "$(mint callback "$MISSING")" PATCH "/execution/callbacks/$MISSING/run" "")
if [ "$r" != "$n" ]; then echo "callback-unknown mismatch" >&2; echo " ref: $r" >&2; echo " nat: $n" >&2; fail=1; fi

echo "fail=$fail"
exit "$fail"
