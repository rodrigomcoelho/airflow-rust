#!/usr/bin/env bash
# E19: Execution API /run keeps the original start_date when resuming from a truthy next_kwargs,
# and next_kwargs updates keep SQL NULL vs JSON null / object shapes like 3.4.1.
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
  stop_native
  (
    export AIRFLOW_HOME="${AIRFLOW_HOME:-/opt/airflow}"
    export AIRFLOW_CONFIG="${AIRFLOW_CONFIG:-$PWD/config/airflow.cfg}"
    export AIRFLOW__CORE__FERNET_KEY="$FERNET_KEY"
    export AIRFLOW__API_AUTH__JWT_SECRET="$SECRET"
    export AIRFLOW__API_AUTH__JWT_ISSUER="${AIRFLOW__API_AUTH__JWT_ISSUER:-airflow}"
    export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="${AIRFLOW__DATABASE__SQL_ALCHEMY_CONN:-postgresql+psycopg://airflow:airflow@localhost:15432/airflow}"
    export EXECUTION_PORT="${NATIVE##*:}"
    exec target/debug/airflow-execution
  ) > /tmp/resume-execution.log 2>&1 &
  NATIVE_PID=$!
  for _ in $(seq 1 30); do
    curl -s -o /dev/null -m 1 "$NATIVE/execution/health" && return 0
    sleep 1
  done
  echo "native Execution API did not start" >&2
  tail -20 /tmp/resume-execution.log >&2 || true
  exit 1
}

fail=0
check() {
  if [ "$1" != "$2" ]; then
    echo "MISMATCH $3: reference [$2], native [$1]" >&2
    fail=1
  fi
}

$COMPOSE start airflow-scheduler airflow-worker airflow-triggerer >/dev/null 2>&1 || true
for _ in $(seq 1 60); do
  code=$(curl -s -o /dev/null -m 2 -w '%{http_code}' "$BASE/api/v2/version" || true)
  [ "$code" = "200" ] && break
  sleep 1
done
sh scripts/db-reset.sh >/dev/null
created=""
for _ in $(seq 1 120); do
  code=$(curl -sS -m 10 -o /tmp/resume-create -w '%{http_code}' -X POST \
    -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
    -d '{"dag_run_id":"resume_fixture","logical_date":"2026-11-20T00:00:00Z"}' \
    "$BASE/api/v2/dags/canary/dagRuns")
  if [ "$code" = "200" ]; then created=1; break; fi
  sleep 0.25
done
[ -n "$created" ] || { echo "cannot create fixture dag run (last $code)" >&2; cat /tmp/resume-create >&2; exit 1; }
for _ in $(seq 1 60); do
  [ "$(psql_q "select count(*) from task_instance where dag_id='canary' and run_id='resume_fixture' and working_set")" -ge 5 ] && break
  sleep 1
done
$COMPOSE stop airflow-scheduler airflow-worker airflow-triggerer >/dev/null
start_native

ti_for() {
  psql_q "select id from task_instance where dag_id='canary' and run_id='resume_fixture' and task_id='$1' and working_set" | tr -d '\r\n'
}
TI_BASH=$(ti_for bash)
TI_PRODUCE=$(ti_for produce)
TI_CONSUME=$(ti_for consume)
TI_FLAKY=$(ti_for flaky)
TI_DEFERRABLE=$(ti_for deferrable)
for ti in "$TI_BASH" "$TI_PRODUCE" "$TI_CONSUME" "$TI_FLAKY" "$TI_DEFERRABLE"; do
  [ -n "$ti" ] || { echo "fixture task instance not found" >&2; exit 1; }
done
TOKEN_BASH=$(mint "$TI_BASH")
TOKEN_PRODUCE=$(mint "$TI_PRODUCE")
TOKEN_CONSUME=$(mint "$TI_CONSUME")
TOKEN_FLAKY=$(mint "$TI_FLAKY")
TOKEN_DEFERRABLE=$(mint "$TI_DEFERRABLE")

reset_ti() {
  local ti="$1" kwargs_sql="$2" state="${3:-queued}"
  local extras="select id from task_instance
                  where dag_id = 'canary' and run_id = 'resume_fixture'
                    and task_id = (select task_id from task_instance where id = '$ti')
                    and id <> '$ti'"
  psql_q "delete from log where task_instance_id in ($extras);
          delete from task_instance where id in ($extras);
          update task_instance set trigger_id = null
           where dag_id = 'canary' and run_id = 'resume_fixture';
          update task_instance
             set trigger_id = null, state = '$state', try_number = 1, max_tries = 0,
                 working_set = true, hostname = 'harness', unixname = 'harness', pid = 1,
                 next_method = null, next_kwargs = $kwargs_sql,
                 start_date = '2026-01-02T03:04:05Z', end_date = null, duration = null,
                 retry_reason = null, retry_delay_override = null, retry_at = null,
                 last_heartbeat_at = null, rendered_map_index = null,
                 updated_at = '2026-01-01T00:00:00Z'
           where id = '$ti';
          delete from log where task_instance_id = '$ti';
          delete from trigger;" >/dev/null
}

row_state() {
  psql_q "select coalesce(state, '-') || '|' ||
                 coalesce(extract(epoch from start_date)::text, 'null') || '|' ||
                 coalesce(extract(epoch from end_date)::text, 'null') || '|' ||
                 coalesce(duration::text, 'null') || '|' ||
                 coalesce(next_kwargs::text, 'SQLNULL') || '|' ||
                 working_set::text || '|' || try_number
          from task_instance where id = '$1'" | tr -d '\r\n'
}

state_probe() {
  local base="$1" ti="$2" token="$3" body="$4" suffix="$5"
  curl -sS -m 10 -o /tmp/resume-body -w '%{http_code}' -X PATCH \
    -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
    -d "$body" "$base/execution/task-instances/$ti/$suffix"
}

run_probe() {
  local base="$1" ti="$2" token="$3"
  state_probe "$base" "$ti" "$token" \
    '{"state":"running","hostname":"harness","unixname":"harness","pid":123,"start_date":"2026-02-03T04:05:06Z"}' \
    run
}

OLD_EPOCH=$(psql_q "select extract(epoch from '2026-01-02T03:04:05Z'::timestamptz)::text" | tr -d '\r\n')
NEW_EPOCH=$(psql_q "select extract(epoch from '2026-02-03T04:05:06Z'::timestamptz)::text" | tr -d '\r\n')
start_epoch() { printf '%s' "$1" | cut -d'|' -f2; }

# /run start_date matrix: SQL NULL, JSON null and {} are falsy; a populated object is resuming.
run_case() {
  local label="$1" kwargs_sql="$2" expected_epoch="$3" expected_kwargs="$4"
  local ref_code nat_code ref_state nat_state
  reset_ti "$TI_BASH" "$kwargs_sql" queued
  ref_code=$(run_probe "$BASE" "$TI_BASH" "$TOKEN_BASH")
  ref_state=$(row_state "$TI_BASH")
  reset_ti "$TI_BASH" "$kwargs_sql" queued
  nat_code=$(run_probe "$NATIVE" "$TI_BASH" "$TOKEN_BASH")
  nat_state=$(row_state "$TI_BASH")
  check "$nat_code" "$ref_code" "run $label status"
  check "$nat_state" "$ref_state" "run $label row"
  check "$ref_code" "200" "run $label reference status"
  check "$(start_epoch "$nat_state")" "$expected_epoch" "run $label start_date"
  check "$(printf '%s' "$nat_state" | cut -d'|' -f5)" "$expected_kwargs" "run $label next_kwargs"
  echo "run-start $label: start_date=$expected_epoch next_kwargs=$expected_kwargs"
}
run_case "sql-null" "null" "$NEW_EPOCH" "SQLNULL"
run_case "json-null" "'null'::jsonb" "$NEW_EPOCH" "null"
run_case "empty-object" "'{}'::jsonb" "$NEW_EPOCH" "{}"
run_case "value-resume" "'{\"event\": \"x\"}'::jsonb" "$OLD_EPOCH" '{"event": "x"}'

# /state clearing writes JSONB null where SQLAlchemy's Core update binds None, and the deferred
# default next_kwargs is {}.
state_case() {
  local label="$1" ti="$2" token="$3" body="$4" kwargs_sql="$5" query_fn="$6"
  local ref_code nat_code ref_row nat_row
  reset_ti "$ti" "$kwargs_sql" running
  ref_code=$(state_probe "$BASE" "$ti" "$token" "$body" state)
  ref_row=$($query_fn "$ti")
  reset_ti "$ti" "$kwargs_sql" running
  nat_code=$(state_probe "$NATIVE" "$ti" "$token" "$body" state)
  nat_row=$($query_fn "$ti")
  check "$nat_code" "$ref_code" "state $label status"
  check "$nat_row" "$ref_row" "state $label row"
  check "$ref_code" "204" "state $label reference status"
  echo "state $label: $nat_row"
}

state_case "success" "$TI_PRODUCE" "$TOKEN_PRODUCE" \
  '{"state":"success","end_date":"2026-01-02T04:05:06Z"}' \
  "'{\"event\": \"x\"}'::jsonb" row_state

retry_rows() {
  psql_q "select coalesce(state, '-') || '|' || coalesce(working_set::text, 'null') || '|' ||
                 coalesce(next_kwargs::text, 'SQLNULL') || '|' || try_number
          from task_instance
         where dag_id = 'canary' and run_id = 'resume_fixture' and task_id = 'consume'
         order by working_set, id" | tr '\n' ';' | tr -d '\r'
}
state_case "up-for-retry" "$TI_CONSUME" "$TOKEN_CONSUME" \
  '{"state":"up_for_retry","end_date":"2026-01-02T04:05:06Z"}' \
  "'{\"event\": \"x\"}'::jsonb" retry_rows

state_case "up-for-reschedule" "$TI_FLAKY" "$TOKEN_FLAKY" \
  '{"state":"up_for_reschedule","end_date":"2026-01-02T04:05:06Z","reschedule_date":"2026-01-02T05:00:00Z"}' \
  "'{\"event\": \"x\"}'::jsonb" row_state

state_case "deferred-default" "$TI_DEFERRABLE" "$TOKEN_DEFERRABLE" \
  '{"state":"deferred","classpath":"my-classpath","next_method":"execute_callback"}' \
  "'{\"event\": \"x\"}'::jsonb" row_state

state_case "deferred-dict" "$TI_BASH" "$TOKEN_BASH" \
  '{"state":"deferred","classpath":"my-classpath","next_method":"execute_callback","next_kwargs":{"event":"y"}}' \
  "'{\"event\": \"x\"}'::jsonb" row_state

if [ "$fail" = "0" ]; then
  echo "RESUME START AND NEXT_KWARGS MATCH"
else
  echo "RESUME START AND NEXT_KWARGS FAILED" >&2
fi
exit "$fail"
