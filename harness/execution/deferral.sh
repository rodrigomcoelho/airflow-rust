#!/usr/bin/env bash
# E20: end-to-end deferred task resume. The worker defers TimeDeltaSensorAsync and resumes it
# through the Execution API; the original start_date must be kept and end_date/duration must match
# the 3.4.1 reference for both the reference API and the native Execution API.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

BASE="${1:-http://localhost:8080}"
REST="${2:-$(cat .dev-token)}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
TOKEN="$(cat .dev-token)"
NATIVE_PID=""

if [ -f .env ]; then set -a; . ./.env; set +a; fi

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
api() { curl -sS -m 30 -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' "$@"; }

stop_native() {
  if [ -n "$NATIVE_PID" ]; then
    kill "$NATIVE_PID" 2>/dev/null || true
    wait "$NATIVE_PID" 2>/dev/null || true
    NATIVE_PID=""
  fi
  pkill -f "target/debug/airflow-execution" 2>/dev/null || true
  for _ in $(seq 1 20); do
    curl -s -o /dev/null -m 1 http://localhost:18093/execution/health || break
    sleep 0.2
  done
}
cleanup() {
  stop_native
  $COMPOSE up -d --force-recreate airflow-worker >/dev/null 2>&1 || true
  $COMPOSE start airflow-scheduler airflow-triggerer airflow-apiserver >/dev/null 2>&1 || true
}
trap cleanup EXIT

start_native() {
  stop_native
  (
    export AIRFLOW_HOME="${AIRFLOW_HOME:-/opt/airflow}"
    export AIRFLOW_CONFIG="${AIRFLOW_CONFIG:-$PWD/config/airflow.cfg}"
    export AIRFLOW__CORE__FERNET_KEY="${FERNET_KEY:-}"
    export AIRFLOW__API_AUTH__JWT_SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
    export AIRFLOW__API_AUTH__JWT_ISSUER="${AIRFLOW__API_AUTH__JWT_ISSUER:-airflow}"
    export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="${AIRFLOW__DATABASE__SQL_ALCHEMY_CONN:-postgresql+psycopg://airflow:airflow@localhost:15432/airflow}"
    export EXECUTION_PORT=18093
    exec target/debug/airflow-execution
  ) > /tmp/deferral-execution.log 2>&1 &
  NATIVE_PID=$!
  for _ in $(seq 1 30); do
    curl -s -o /dev/null -m 1 http://localhost:18093/execution/health && return 0
    sleep 1
  done
  echo "native Execution API did not start" >&2
  tail -20 /tmp/deferral-execution.log >&2 || true
  exit 1
}

wait_api() {
  for _ in $(seq 1 60); do
    code=$(curl -s -o /dev/null -m 2 -w '%{http_code}' "$BASE/api/v2/version" || true)
    [ "$code" = "200" ] && return 0
    sleep 1
  done
  echo "reference API is not ready" >&2
  exit 1
}

run_side() {
  local label="$1"
  local run_id="deferral_${label}"
  sh scripts/db-reset.sh >/dev/null
  wait_api
  local code
  for _ in $(seq 1 120); do
    code=$(api -o /tmp/deferral-unpause -w '%{http_code}' -X PATCH \
      -d '{"is_paused":false}' "$BASE/api/v2/dags/canary" || true)
    [ "$code" = "200" ] && break
    sleep 0.5
  done
  [ "$code" = "200" ] || { echo "$label: cannot unpause canary ($code)" >&2; cat /tmp/deferral-unpause >&2 || true; exit 1; }
  code=$(api -o /tmp/deferral-create -w '%{http_code}' -X POST \
    -d "{\"dag_run_id\":\"$run_id\",\"logical_date\":\"2026-11-21T00:00:00Z\"}" \
    "$BASE/api/v2/dags/canary/dagRuns")
  [ "$code" = "200" ] || { echo "$label: cannot create run ($code)" >&2; cat /tmp/deferral-create >&2 || true; exit 1; }

  local deferred_start="" state=""
  for _ in $(seq 1 240); do
    row=$(psql_q "select coalesce(state, '-') || '|' || coalesce(extract(epoch from start_date)::text, 'null')
                    from task_instance
                   where dag_id = 'canary' and run_id = '$run_id'
                     and task_id = 'deferrable' and working_set" | tr -d '\r\n')
    state=$(printf '%s' "$row" | cut -d'|' -f1)
    if [ "$state" = "deferred" ]; then
      deferred_start=$(printf '%s' "$row" | cut -d'|' -f2)
      break
    fi
    if [ "$state" = "success" ] || [ "$state" = "failed" ]; then
      echo "$label: task ended without an observed deferred state ($state)" >&2
      exit 1
    fi
    sleep 0.25
  done
  [ -n "$deferred_start" ] && [ "$deferred_start" != "null" ] || {
    echo "$label: deferred state not observed (last state=$state)" >&2
    exit 1
  }

  for _ in $(seq 1 240); do
    state=$(psql_q "select coalesce(state, 'null') from dag_run where dag_id = 'canary' and run_id = '$run_id'" | tr -d '\r\n')
    case "$state" in success|failed) break ;; esac
    sleep 0.25
  done
  row=$(psql_q "select coalesce(state, '-') || '|' ||
                       coalesce(extract(epoch from start_date)::text, 'null') || '|' ||
                       coalesce(extract(epoch from end_date)::text, 'null') || '|' ||
                       coalesce(duration::text, 'null')
                  from task_instance
                 where dag_id = 'canary' and run_id = '$run_id'
                   and task_id = 'deferrable' and working_set" | tr -d '\r\n')
  local final_state final_start end_date duration
  final_state=$(printf '%s' "$row" | cut -d'|' -f1)
  final_start=$(printf '%s' "$row" | cut -d'|' -f2)
  end_date=$(printf '%s' "$row" | cut -d'|' -f3)
  duration=$(printf '%s' "$row" | cut -d'|' -f4)
  [ "$final_state" = "success" ] && [ "$final_state" = "$state" ] || {
    echo "$label: task/run did not succeed (task=$final_state run=$state)" >&2
    exit 1
  }
  [ "$final_start" != "null" ] && [ "$end_date" != "null" ] && [ "$duration" != "null" ] || {
    echo "$label: missing start/end/duration ($row)" >&2
    exit 1
  }
  local kept="0" consistent="0" ordered="0" range_ok="0"
  [ "$final_start" = "$deferred_start" ] && kept="1"
  consistent=$(python3 - "$final_start" "$end_date" "$duration" <<'PY'
import sys
start, end, duration = map(float, sys.argv[1:4])
print(1 if abs((end - start) - duration) <= 0.01 else 0)
PY
)
  ordered=$(python3 - "$final_start" "$end_date" <<'PY'
import sys
start, end = map(float, sys.argv[1:3])
print(1 if end > start else 0)
PY
)
  range_ok=$(python3 - "$duration" <<'PY'
import sys
duration = float(sys.argv[1])
print(1 if 4.0 <= duration <= 120.0 else 0)
PY
)
  echo "$label: state=$final_state start_kept=$kept deferred_start=$deferred_start final_start=$final_start end=$end_date duration=$duration duration_consistent=$consistent ordered=$ordered range_ok=$range_ok"
  [ "$kept" = "1" ] && [ "$consistent" = "1" ] && [ "$ordered" = "1" ] && [ "$range_ok" = "1" ] || {
    echo "$label: deferred resume invariants failed" >&2
    exit 1
  }
  printf '%s|%s|%s|%s|%s\n' "$final_state" "$kept" "$consistent" "$ordered" "$range_ok"
}

$COMPOSE up -d airflow-apiserver airflow-scheduler airflow-triggerer airflow-worker >/dev/null
wait_api

reference_result=$(run_side reference)
echo "$reference_result" | head -1
native_result=""
$COMPOSE -f compose.execution.yaml up -d --force-recreate airflow-worker >/dev/null
start_native
native_result=$(run_side native)
echo "$native_result" | head -1
ref_shape=$(printf '%s' "$reference_result" | tail -1)
nat_shape=$(printf '%s' "$native_result" | tail -1)
if [ "$nat_shape" != "$ref_shape" ]; then
  echo "MISMATCH deferred resume shape: reference [$ref_shape] native [$nat_shape]" >&2
  exit 1
fi
echo "DEFERRED RESUME MATCHES 3.4.1"
