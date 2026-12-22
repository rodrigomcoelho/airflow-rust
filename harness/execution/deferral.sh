#!/usr/bin/env bash
# E20: end-to-end deferred task resume. The worker defers the probe tasks on a DateTimeTrigger and
# resumes them through the Execution API: a populated next_kwargs must keep the original start_date,
# an empty one must write the resume start_date, matching the 3.4.1 reference.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

BASE="${1:-http://localhost:8080}"
REST="${2:-$(cat .dev-token)}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
NATIVE_PID=""
PROBE_DAG="deferral_probe"
PROBE_SRC="harness/execution/fixtures/deferral_probe.py"
PROBE_DST="dags/deferral_probe.py"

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
  rm -f "$PROBE_DST"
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

# probe_rows prints one "task_id|state|start|end|duration|next_kwargs" line per probe task.
probe_rows() {
  psql_q "select task_id || '|' ||
                 coalesce(state, '-') || '|' ||
                 coalesce(extract(epoch from start_date)::text, 'null') || '|' ||
                 coalesce(extract(epoch from end_date)::text, 'null') || '|' ||
                 coalesce(duration::text, 'null') || '|' ||
                 coalesce(next_kwargs::text, 'SQLNULL')
            from task_instance
           where dag_id = '$PROBE_DAG' and run_id = '$1' and working_set
           order by task_id" | tr -d '\r'
}
task_row() { printf '%s\n' "$1" | grep "^$2|" || true; }

# span_check <start> <end> <min>: end > start, end - start >= min and duration == end - start.
span_check() {
  python3 - "$@" <<'PY'
import sys
start, end, minimum = map(float, sys.argv[1:4])
print(1 if end > start and end - start >= minimum else 0)
PY
}

# duration_check <start> <end> <duration>: the stored duration is end - start.
duration_check() {
  python3 - "$@" <<'PY'
import sys
start, end, duration = map(float, sys.argv[1:4])
print(1 if end > start and abs((end - start) - duration) <= 0.01 else 0)
PY
}

# check_resumed <label> <task> <expected deferred next_kwargs> <deferred row> <final row> <run state>
# The resume must keep the start_date stored while deferred and the task must span the wait.
check_resumed() {
  local label="$1" task="$2" want_next="$3" deferred="$4" final="$5" run_state="$6"
  local d_start d_next state start end duration next_kwargs span duration_ok
  d_start=$(printf '%s' "$deferred" | cut -d'|' -f3)
  d_next=$(printf '%s' "$deferred" | cut -d'|' -f6)
  state=$(printf '%s' "$final" | cut -d'|' -f2)
  start=$(printf '%s' "$final" | cut -d'|' -f3)
  end=$(printf '%s' "$final" | cut -d'|' -f4)
  duration=$(printf '%s' "$final" | cut -d'|' -f5)
  next_kwargs=$(printf '%s' "$final" | cut -d'|' -f6)
  [ "$d_next" = "$want_next" ] || { echo "$label/$task: deferred next_kwargs is $d_next, want $want_next" >&2; exit 1; }
  [ "$state" = "success" ] && [ "$run_state" = "success" ] || { echo "$label/$task: task/run did not succeed (task=$state run=$run_state)" >&2; exit 1; }
  [ "$start" != "null" ] && [ "$end" != "null" ] && [ "$duration" != "null" ] || { echo "$label/$task: missing start/end/duration ([$final])" >&2; exit 1; }
  [ "$start" = "$d_start" ] || { echo "$label/$task: start_date changed on resume ($d_start -> $start)" >&2; exit 1; }
  [ "$next_kwargs" = "null" ] || { echo "$label/$task: final next_kwargs is $next_kwargs, want JSON null" >&2; exit 1; }
  span=$(span_check "$start" "$end" 9)
  duration_ok=$(duration_check "$start" "$end" "$duration")
  [ "$span" = "1" ] || { echo "$label/$task: spanned $start..$end, want >= 9 s" >&2; exit 1; }
  [ "$duration_ok" = "1" ] || { echo "$label/$task: duration $duration is not end - start ($start..$end)" >&2; exit 1; }
}

run_side() {
  local label="$1"
  local run_id="deferral_${label}"
  sh scripts/db-reset.sh >/dev/null
  wait_api

  local code=""
  for _ in $(seq 1 120); do
    code=$(api -o /tmp/deferral-unpause -w '%{http_code}' -X PATCH \
      -d '{"is_paused":false}' "$BASE/api/v2/dags/$PROBE_DAG" || true)
    [ "$code" = "200" ] && break
    sleep 0.5
  done
  [ "$code" = "200" ] || { echo "$label: cannot unpause $PROBE_DAG ($code)" >&2; cat /tmp/deferral-unpause >&2 || true; exit 1; }

  code=""
  for _ in $(seq 1 120); do
    code=$(api -o /tmp/deferral-create -w '%{http_code}' -X POST \
      -d "{\"dag_run_id\":\"$run_id\",\"logical_date\":\"$(date -u +%Y-%m-%dT%H:%M:%SZ)\"}" \
      "$BASE/api/v2/dags/$PROBE_DAG/dagRuns")
    [ "$code" = "200" ] && break
    [ "$code" = "409" ] && break
    sleep 0.5
  done
  [ "$code" = "200" ] || { echo "$label: cannot create run ($code)" >&2; cat /tmp/deferral-create >&2 || true; exit 1; }

  # The deferred state must be observed for both tasks: the wait proves the task deferred on its
  # own trigger, and the stored row is what the resume must preserve.
  local rows="" with="" without="" row state start end duration next_kwargs
  for _ in $(seq 1 240); do
    rows=$(probe_rows "$run_id")
    if [ -z "$with" ]; then
      row=$(task_row "$rows" defer_with_kwargs)
      if [ "$(printf '%s' "$row" | cut -d'|' -f2)" = "deferred" ]; then with="$row"; fi
    fi
    if [ -z "$without" ]; then
      row=$(task_row "$rows" defer_no_kwargs)
      if [ "$(printf '%s' "$row" | cut -d'|' -f2)" = "deferred" ]; then without="$row"; fi
    fi
    [ -n "$with" ] && [ -n "$without" ] && break
    sleep 0.25
  done
  [ -n "$with" ] || { echo "$label: defer_with_kwargs was never observed deferred" >&2; exit 1; }
  [ -n "$without" ] || { echo "$label: defer_no_kwargs was never observed deferred" >&2; exit 1; }

  local run_state=""
  for _ in $(seq 1 240); do
    run_state=$(psql_q "select coalesce(state, 'null') from dag_run where dag_id = '$PROBE_DAG' and run_id = '$run_id'" | tr -d '\r\n')
    case "$run_state" in success|failed) break ;; esac
    sleep 0.25
  done

  rows=$(probe_rows "$run_id")
  local with_final without_final
  with_final=$(task_row "$rows" defer_with_kwargs)
  without_final=$(task_row "$rows" defer_no_kwargs)
  echo "$label: with=[$with_final] deferred=[$with] without=[$without_final] deferred=[$without] run=$run_state" >&2
  check_resumed "$label" defer_with_kwargs '{"token": 1}' "$with" "$with_final" "$run_state"
  check_resumed "$label" defer_no_kwargs '{}' "$without" "$without_final" "$run_state"
  echo "with_kwargs=success,start_kept,span_ge_9;no_kwargs=success,start_kept,span_ge_9"
}

cp "$PROBE_SRC" "$PROBE_DST"
# Recreate the shared stack from this checkout so the Dag mounts point here, not at whichever
# workspace last brought it up.
$COMPOSE up -d --force-recreate >/dev/null
wait_api
docker exec airflow-original-airflow-dag-processor-1 test -f "/opt/airflow/dags/$(basename "$PROBE_DST")" || {
  echo "deferral_probe.py is not mounted in the dag processor" >&2
  exit 1
}

reference_shape=$(run_side reference | tail -1)
echo "reference: $reference_shape"
$COMPOSE -f compose.execution.yaml up -d --force-recreate airflow-worker >/dev/null
start_native
native_shape=$(run_side native | tail -1)
echo "native: $native_shape"
if [ "$native_shape" != "$reference_shape" ]; then
  echo "MISMATCH deferred resume shape: reference [$reference_shape] native [$native_shape]" >&2
  exit 1
fi
echo "DEFERRED RESUME MATCHES 3.4.1"
