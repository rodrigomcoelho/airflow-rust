#!/usr/bin/env bash
# E11: the asset state store — interop, writer attribution, 404s and delete/clear.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

BASE="${1:-http://localhost:8080}"
NATIVE="${2:-http://localhost:18093}"
REST="$(cat rust/.dev-token)"
SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
COMPOSE="docker compose -p airflow-original -f docker-compose.yaml -f compose.harness.yaml"

psql_q() {
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null
}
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
request() {
  local base="$1" token="$2" method="$3" path="$4" body="${5:-}"
  if [ -n "$body" ]; then
    curl -sS -X "$method" -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d "$body" -w '\n<<%{http_code}>>\n' "$base$path"
  else
    curl -sS -X "$method" -H "Authorization: Bearer $token" -w '\n<<%{http_code}>>\n' "$base$path"
  fi
}
code() { grep -o '<<[0-9]*>>' | tr -d '<>'; }
body_of() { grep -v '^<<[0-9]*>>$' | tr -d '\n'; }

sh scripts/db-reset.sh >/dev/null
pkill -f airflow-execution 2>/dev/null || true
(sh scripts/run-rust-execution.sh > /tmp/asset-state-execution.log 2>&1 &)
for _ in $(seq 1 30); do
  curl -s -o /dev/null -m 1 http://localhost:18093/execution/health && break
  sleep 1
done
cleanup() {
  pkill -f airflow-execution 2>/dev/null || true
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
}
trap cleanup EXIT

curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"asset_1","logical_date":"2026-11-19T00:00:00Z"}' \
  "$BASE/api/v2/dags/canary/dagRuns"
for _ in $(seq 1 60); do
  [ "$(psql_q "select count(*) from task_instance where dag_id='canary' and run_id='asset_1' and working_set")" -ge 5 ] && break
  sleep 1
done
$COMPOSE stop airflow-scheduler airflow-worker >/dev/null
# The worker may have already started `bash`; pin the attempt number so both writers see the same
# attribution.
psql_q "update task_instance set try_number = 0 where dag_id = 'canary' and run_id = 'asset_1'" >/dev/null
TI=$(psql_q "select id from task_instance where dag_id='canary' and run_id='asset_1' and task_id='bash' and working_set")
TOKEN=$(mint "$TI")
read -r NAME URI <<<"$(psql_q "select a.name || ' ' || a.uri from asset a join asset_active aa on aa.name = a.name and aa.uri = a.uri order by a.id limit 1")"

suffix="name=$(python3 -c "import urllib.parse,sys;print(urllib.parse.quote(sys.argv[1]))" "$NAME")"
urisuffix="uri=$(python3 -c "import urllib.parse,sys;print(urllib.parse.quote(sys.argv[1], safe=''))" "$URI")"

fail=0
check() { [ "$1" = "$2" ] || { echo "MISMATCH $3: expected [$2], got [$1]" >&2; fail=1; }; }

check "$(request "$BASE" "$TOKEN" PUT "/execution/store/asset/by-name/value?$suffix&key=progress" '{"value":{"a":1}}' | code)" "204" "reference PUT"
check "$(request "$NATIVE" "$TOKEN" GET "/execution/store/asset/by-name/value?$suffix&key=progress")" \
  '{"value":{"a":1}}
<<200>>' "native reads by name"
check "$(request "$NATIVE" "$TOKEN" GET "/execution/store/asset/by-uri/value?$urisuffix&key=progress")" \
  '{"value":{"a":1}}
<<200>>' "native reads by uri"
check "$(psql_q "select last_updated_by_kind || '|' || last_updated_by_dag_id || '|' || last_updated_by_run_id || '|' || last_updated_by_task_id || '|' || last_updated_by_map_index || '|' || last_updated_by_region_index || '|' || last_updated_by_try_number || '|' || (last_updated_by_task_instance_id is not null)::text from asset_state_store where key='progress'")" \
  "task|canary|asset_1|bash|-1|-1|0|true" "writer attribution"
check "$(psql_q "select value from asset_state_store where key='progress'")" '{"a": 1}' "json.dumps text"

check "$(request "$NATIVE" "$TOKEN" PUT "/execution/store/asset/by-uri/value?$urisuffix&key=native_key" '{"value":"text"}' | code)" "204" "native PUT"
check "$(request "$BASE" "$TOKEN" GET "/execution/store/asset/by-uri/value?$urisuffix&key=native_key")" \
  '{"value":"text"}
<<200>>' "reference reads the native write"

check "$(request "$BASE" "$TOKEN" GET "/execution/store/asset/by-name/value?$suffix&key=missing")" \
  '{"detail":{"reason":"not_found","message":"Asset state store key '"'"'missing'"'"' not found"}}
<<404>>' "missing key on the reference"
check "$(request "$NATIVE" "$TOKEN" GET "/execution/store/asset/by-name/value?$suffix&key=missing")" \
  '{"detail":{"reason":"not_found","message":"Asset state store key '"'"'missing'"'"' not found"}}
<<404>>' "missing key on the native"
check "$(request "$NATIVE" "$TOKEN" GET "/execution/store/asset/by-name/value?name=nope&key=x")" \
  '{"detail":{"reason":"not_found","message":"Asset with name='"'"'nope'"'"' not found"}}
<<404>>' "unknown asset"

check "$(request "$NATIVE" "$TOKEN" DELETE "/execution/store/asset/by-name/value?$suffix&key=progress" | code)" "204" "native DELETE key"
check "$(request "$BASE" "$TOKEN" GET "/execution/store/asset/by-name/value?$suffix&key=progress" | code)" "404" "reference sees the delete"
check "$(request "$BASE" "$TOKEN" DELETE "/execution/store/asset/by-uri/clear?$urisuffix" | code)" "204" "reference clear"
check "$(request "$NATIVE" "$TOKEN" GET "/execution/store/asset/by-uri/value?$urisuffix&key=native_key" | code)" "404" "native sees the clear"

[ "$fail" = "0" ] && echo "ASSET STATE STORE MATCHES"
exit "$fail"
