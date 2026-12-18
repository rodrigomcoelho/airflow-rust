#!/usr/bin/env bash
# E18: Execution API version negotiation and deferred trigger_kwargs validation/encryption,
# compared against the Airflow 3.4.1 reference.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

BASE="${1:-http://localhost:8080}"
NATIVE="${2:-http://localhost:18093}"
REST="${3:-$(cat .dev-token)}"
SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"

if [ -f .env ]; then set -a; . ./.env; set +a; fi
FERNET_KEY="${FERNET_KEY:-}"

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

NATIVE_PID=""
stop_native() {
  if [ -n "$NATIVE_PID" ]; then
    kill "$NATIVE_PID" 2>/dev/null || true
    wait "$NATIVE_PID" 2>/dev/null || true
    NATIVE_PID=""
  fi
  pkill -f "target/debug/airflow-execution" 2>/dev/null || true
  for _ in $(seq 1 20); do
    curl -s -o /dev/null -m 1 "$NATIVE/execution/health" || break
    sleep 0.2
  done
}
cleanup() {
  stop_native
  $COMPOSE start airflow-scheduler airflow-worker airflow-triggerer >/dev/null 2>&1 || true
}
trap cleanup EXIT

start_native() {
  local key="$1" log="$2" port="${NATIVE##*:}"
  stop_native
  (
    export AIRFLOW_HOME="${AIRFLOW_HOME:-/opt/airflow}"
    export AIRFLOW_CONFIG="${AIRFLOW_CONFIG:-$PWD/config/airflow.cfg}"
    export AIRFLOW__CORE__FERNET_KEY="$key"
    export AIRFLOW__API_AUTH__JWT_SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
    export AIRFLOW__API_AUTH__JWT_ISSUER="${AIRFLOW__API_AUTH__JWT_ISSUER:-airflow}"
    export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="${AIRFLOW__DATABASE__SQL_ALCHEMY_CONN:-postgresql+psycopg://airflow:airflow@localhost:15432/airflow}"
    export EXECUTION_PORT="$port"
    exec target/debug/airflow-execution
  ) > "$log" 2>&1 &
  NATIVE_PID=$!
  for _ in $(seq 1 30); do
    curl -s -o /dev/null -m 1 "$NATIVE/execution/health" && return 0
    sleep 1
  done
  echo "native Execution API did not start" >&2
  tail -20 "$log" >&2 || true
  exit 1
}

fail=0
check() {
  if [ "$1" != "$2" ]; then
    echo "MISMATCH $3: expected [$2], got [$1]" >&2
    fail=1
  fi
}

version_probe() {
  local base="$1" header="$2" code av
  local args=(-sS -m 10 -D /tmp/version-kwargs-hdr -o /tmp/version-kwargs-body -w '%{http_code}')
  if [ -n "$header" ]; then args+=(-H "$header"); fi
  args+=("$base/execution/health")
  code=$(curl "${args[@]}")
  av=$(grep -i '^airflow-api-version:' /tmp/version-kwargs-hdr | tr -d '\r' | sed -E 's/^[^:]+:[[:space:]]*//' || true)
  printf '%s|%s|%s' "$code" "$av" "$(cat /tmp/version-kwargs-body)"
}

compare_version() {
  local label="$1" header="$2" expected="${3:-}" reference native
  reference=$(version_probe "$BASE" "$header")
  native=$(version_probe "$NATIVE" "$header")
  check "$native" "$reference" "version $label against reference"
  if [ -n "$expected" ]; then check "$native" "$expected" "version $label"; fi
}

state_probe() {
  local base="$1" version="$2" body="$3" code av
  local args=(-sS -m 10 -D /tmp/version-kwargs-hdr -o /tmp/version-kwargs-body -w '%{http_code}'
    -X PATCH -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d "$body")
  if [ -n "$version" ]; then args+=(-H "Airflow-API-Version: $version"); fi
  args+=("$base/execution/task-instances/$TI/state")
  code=$(curl "${args[@]}")
  av=$(grep -i '^airflow-api-version:' /tmp/version-kwargs-hdr | tr -d '\r' | sed -E 's/^[^:]+:[[:space:]]*//' || true)
  printf '%s|%s|%s' "$code" "$av" "$(cat /tmp/version-kwargs-body)"
}

db_state() {
  psql_q "select coalesce(ti.state, 'null') || '|' || (ti.trigger_id is not null)::text || '|' ||
                 coalesce(ti.next_method, 'null') || '|' || (select count(*) from trigger)::text || '|' ||
                 coalesce((select classpath from trigger limit 1), '-') || '|' ||
                 coalesce((select queue from trigger limit 1), '-') || '|' ||
                 coalesce((select trigger_timeout::text from trigger limit 1), '-')
            from task_instance ti where ti.id = '$TI'" | tr -d '\r\n'
}
db_kwargs() { psql_q "select coalesce((select kwargs from trigger limit 1), '')" | tr -d '\r\n'; }

decrypt_kwargs() {
  $COMPOSE exec -T airflow-apiserver python3 -c '
import json, sys
from cryptography.fernet import Fernet
raw = sys.stdin.read().strip()
if raw.startswith("{"):
    value = json.loads(raw)
else:
    value = json.loads(Fernet(sys.argv[1].encode()).decrypt(raw.encode()).decode())
print(json.dumps(value, sort_keys=True, separators=(",", ":")))
' "$FERNET_KEY" <<<"$1"
}

reset_ti() {
  psql_q "update task_instance
             set state = 'running', next_method = null, next_kwargs = null,
                 trigger_id = null, trigger_timeout = null,
                 hostname = 'harness', unixname = 'harness', pid = 1, start_date = now(),
                 working_set = true
           where id = '$TI';
          delete from trigger;" >/dev/null
}

state_case() {
  local label="$1" version="$2" body="$3" expected="${4:-}" expected_json="${5:-}"
  local reference reference_meta reference_kwargs native native_meta native_kwargs

  reset_ti
  reference=$(state_probe "$BASE" "$version" "$body")
  reference_meta=$(db_state)
  reference_kwargs=$(db_kwargs)

  reset_ti
  native=$(state_probe "$NATIVE" "$version" "$body")
  native_meta=$(db_state)
  native_kwargs=$(db_kwargs)

  check "$native" "$reference" "state $label response against reference"
  if [ -n "$expected" ]; then check "$native" "$expected" "state $label response"; fi
  check "$native_meta" "$reference_meta" "state $label rows against reference"

  if [ -n "$expected_json" ]; then
    check "$(echo "$native_meta" | cut -d'|' -f1-5)" "deferred|true|execute_callback|1|my-classpath" "state $label task instance"
    check "$(echo "$native_meta" | cut -d'|' -f6-7)" "-|-" "state $label trigger timeout"
    if [ -n "$FERNET_KEY" ]; then
      case "$native_kwargs" in
        "{"*) echo "MISMATCH state $label kwargs are plaintext, expected encrypted" >&2; fail=1 ;;
      esac
      case "$reference_kwargs" in
        "{"*) echo "MISMATCH state $label reference kwargs are plaintext, expected encrypted" >&2; fail=1 ;;
      esac
    fi
    check "$(decrypt_kwargs "$native_kwargs")" "$expected_json" "state $label stored kwargs"
    check "$(decrypt_kwargs "$reference_kwargs")" "$expected_json" "state $label reference kwargs"
  else
    check "$native_meta" "running|false|null|0|-|-|-" "state $label leaves no trigger"
    check "$reference_meta" "running|false|null|0|-|-|-" "state $label reference leaves no trigger"
  fi
}

sh scripts/db-reset.sh >/dev/null

created=""
for _ in $(seq 1 120); do
  code=$(curl -sS -m 10 -o /tmp/version-kwargs-create -w '%{http_code}' -X POST \
    -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
    -d '{"dag_run_id":"version_kwargs","logical_date":"2026-11-19T00:00:00Z"}' \
    "$BASE/api/v2/dags/canary/dagRuns")
  if [ "$code" = "200" ]; then created=1; break; fi
  sleep 0.25
done
[ -n "$created" ] || { echo "cannot create fixture dag run (last $code)" >&2; cat /tmp/version-kwargs-create >&2; exit 1; }
for _ in $(seq 1 60); do
  [ "$(psql_q "select count(*) from task_instance where dag_id='canary' and run_id='version_kwargs' and working_set")" -ge 5 ] && break
  sleep 1
done
$COMPOSE stop airflow-scheduler airflow-worker airflow-triggerer >/dev/null

TI=$(psql_q "select id from task_instance where dag_id='canary' and run_id='version_kwargs' and task_id='bash' and working_set" | tr -d '\r\n')
[ -n "$TI" ] || { echo "fixture task instance not found" >&2; exit 1; }
TOKEN=$(mint "$TI")
start_native "$FERNET_KEY" /tmp/version-kwargs-execution.log

# Version negotiation: header matching is case-insensitive, default is head, dates waterfall to
# the closest supported version, older than 2025-04-11 is 404, malformed dates are 422.
compare_version "absent" "" '200|2026-12-01|{"status":"healthy"}'
compare_version "head" "Airflow-API-Version: 2026-12-01" '200|2026-12-01|{"status":"healthy"}'
compare_version "previous" "airflow-api-version: 2026-10-30" '200|2026-10-30|{"status":"healthy"}'
compare_version "upper" "AIRFLOW-API-VERSION: 2026-10-30" '200|2026-10-30|{"status":"healthy"}'
compare_version "mixed" "Airflow-Api-Version: 2026-10-30" '200|2026-10-30|{"status":"healthy"}'
compare_version "between" "Airflow-API-Version: 2026-11-15" '200|2026-10-30|{"status":"healthy"}'
compare_version "older between" "Airflow-API-Version: 2025-05-01" '200|2025-04-28|{"status":"healthy"}'
compare_version "oldest" "Airflow-API-Version: 2025-04-11" '200|2025-04-11|{"status":"healthy"}'
compare_version "future" "Airflow-API-Version: 2027-01-01" '200|2026-12-01|{"status":"healthy"}'
compare_version "too old" "Airflow-API-Version: 2025-04-10" '404|2025-04-10|{"detail":"Not Found"}'
compare_version "ancient" "Airflow-API-Version: 1999-01-01" '404|1999-01-01|{"detail":"Not Found"}'
compare_version "invalid" "Airflow-API-Version: garbage" \
  '422|2026-12-01|{"detail":[{"type":"date_from_datetime_parsing","loc":["header","Airflow-API-Version"],"msg":"Input should be a valid date or datetime, input is too short","input":"garbage","ctx":{"error":"input is too short"}}]}'
compare_version "invalid calendar" "Airflow-API-Version: 2026-02-30" \
  '422|2025-11-05|{"detail":[{"type":"date_from_datetime_parsing","loc":["header","Airflow-API-Version"],"msg":"Input should be a valid date or datetime, day value is outside expected range","input":"2026-02-30","ctx":{"error":"day value is outside expected range"}}]}'
compare_version "invalid month" "Airflow-API-Version: 2026-13-01" \
  '422|2026-12-01|{"detail":[{"type":"date_from_datetime_parsing","loc":["header","Airflow-API-Version"],"msg":"Input should be a valid date or datetime, month value is outside expected range of 1-12","input":"2026-13-01","ctx":{"error":"month value is outside expected range of 1-12"}}]}'

BODY_BASE='{"state":"deferred","classpath":"my-classpath","next_method":"execute_callback"}'
BODY_DICT='{"state":"deferred","classpath":"my-classpath","next_method":"execute_callback","trigger_kwargs":{"key":"value","n":1}}'
BODY_STRING='{"state":"deferred","classpath":"my-classpath","next_method":"execute_callback","trigger_kwargs":"{\"key\": \"value\"}"}'
BODY_EMPTY='{"state":"deferred","classpath":"my-classpath","next_method":"execute_callback","trigger_kwargs":{}}'
BODY_NULL='{"state":"deferred","classpath":"my-classpath","next_method":"execute_callback","trigger_kwargs":null}'
BODY_ARRAY='{"state":"deferred","classpath":"my-classpath","next_method":"execute_callback","trigger_kwargs":[1,2]}'
BODY_NUMBER='{"state":"deferred","classpath":"my-classpath","next_method":"execute_callback","trigger_kwargs":123}'

LEGACY_NULL='422|2026-10-30|{"detail":[{"type":"dict_type","loc":["body","deferred","trigger_kwargs","dict[str,json-or-python[json=any,python=tagged-union[list[...],dict[str,...],str,bool,int,float,none]]]"],"msg":"Input should be a valid dictionary","input":null},{"type":"string_type","loc":["body","deferred","trigger_kwargs","str"],"msg":"Input should be a valid string","input":null}]}'
LEGACY_ARRAY='422|2026-10-30|{"detail":[{"type":"dict_type","loc":["body","deferred","trigger_kwargs","dict[str,json-or-python[json=any,python=tagged-union[list[...],dict[str,...],str,bool,int,float,none]]]"],"msg":"Input should be a valid dictionary","input":[1,2]},{"type":"string_type","loc":["body","deferred","trigger_kwargs","str"],"msg":"Input should be a valid string","input":[1,2]}]}'
LEGACY_NUMBER='422|2026-10-30|{"detail":[{"type":"dict_type","loc":["body","deferred","trigger_kwargs","dict[str,json-or-python[json=any,python=tagged-union[list[...],dict[str,...],str,bool,int,float,none]]]"],"msg":"Input should be a valid dictionary","input":123},{"type":"string_type","loc":["body","deferred","trigger_kwargs","str"],"msg":"Input should be a valid string","input":123}]}'

state_case "head absent" "" "$BODY_BASE" '204|2026-12-01|' '{}'
state_case "head empty" "" "$BODY_EMPTY" '204|2026-12-01|' '{}'
state_case "head dict" "2026-12-01" "$BODY_DICT" '204|2026-12-01|' '{"key":"value","n":1}'
state_case "head string" "2026-12-01" "$BODY_STRING" \
  '422|2026-12-01|{"detail":[{"type":"dict_type","loc":["body","deferred","trigger_kwargs"],"msg":"Input should be a valid dictionary","input":"{\"key\": \"value\"}"}]}'
state_case "head null" "2026-12-01" "$BODY_NULL" \
  '422|2026-12-01|{"detail":[{"type":"dict_type","loc":["body","deferred","trigger_kwargs"],"msg":"Input should be a valid dictionary","input":null}]}'
state_case "head array" "2026-12-01" "$BODY_ARRAY" \
  '422|2026-12-01|{"detail":[{"type":"dict_type","loc":["body","deferred","trigger_kwargs"],"msg":"Input should be a valid dictionary","input":[1,2]}]}'
state_case "head number" "2026-12-01" "$BODY_NUMBER" \
  '422|2026-12-01|{"detail":[{"type":"dict_type","loc":["body","deferred","trigger_kwargs"],"msg":"Input should be a valid dictionary","input":123}]}'
state_case "legacy string" "2026-10-30" "$BODY_STRING" \
  '422|2026-10-30|{"detail":{"reason":"invalid_trigger_kwargs","message":"trigger_kwargs must be a serialized dict, not a string"}}'
state_case "legacy dict" "2026-10-30" "$BODY_DICT" '204|2026-10-30|' '{"key":"value","n":1}'
state_case "legacy absent" "2026-10-30" "$BODY_BASE" '204|2026-10-30|' '{}'
state_case "legacy null" "2026-10-30" "$BODY_NULL" "$LEGACY_NULL"
state_case "legacy array" "2026-10-30" "$BODY_ARRAY" "$LEGACY_ARRAY"
state_case "legacy number" "2026-10-30" "$BODY_NUMBER" "$LEGACY_NUMBER"
state_case "oldest null" "2025-04-11" "$BODY_NULL" \
  '422|2025-04-11|{"detail":[{"type":"dict_type","loc":["body","deferred","trigger_kwargs","dict[str,any]"],"msg":"Input should be a valid dictionary","input":null},{"type":"string_type","loc":["body","deferred","trigger_kwargs","str"],"msg":"Input should be a valid string","input":null}]}'
state_case "waterfall string" "2026-11-15" "$BODY_STRING" \
  '422|2026-10-30|{"detail":{"reason":"invalid_trigger_kwargs","message":"trigger_kwargs must be a serialized dict, not a string"}}'

# Keyless storage is plain JSON starting with `{`; a malformed key is a 500 that stores nothing.
start_native "" /tmp/version-kwargs-keyless.log
reset_ti
check "$(state_probe "$NATIVE" "2026-12-01" "$BODY_DICT")" '204|2026-12-01|' "keyless deferred status"
KEYLESS_META=$(db_state)
KEYLESS_KWARGS=$(db_kwargs)
check "$(echo "$KEYLESS_META" | cut -d'|' -f1-5)" "deferred|true|execute_callback|1|my-classpath" "keyless task instance"
case "$KEYLESS_KWARGS" in
  "{"*) ;;
  *) echo "MISMATCH keyless kwargs: expected plaintext JSON, got [$KEYLESS_KWARGS]" >&2; fail=1 ;;
esac
check "$(printf '%s' "$KEYLESS_KWARGS" | python3 -c 'import json,sys; print(json.dumps(json.load(sys.stdin), sort_keys=True, separators=(",", ":")))')" \
  '{"key":"value","n":1}' "keyless stored kwargs"

start_native "not-a-fernet-key" /tmp/version-kwargs-badkey.log
reset_ti
check "$(state_probe "$NATIVE" "2026-12-01" "$BODY_DICT")" \
  '500|2026-12-01|{"detail":"Internal Server Error"}' "malformed key response"
check "$(db_state)" "running|false|null|0|-|-|-" "malformed key leaves state unchanged"

[ "$fail" = "0" ] && echo "VERSION AND TRIGGER KWARGS MATCH"
exit "$fail"
