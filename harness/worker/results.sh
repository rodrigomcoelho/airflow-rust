#!/usr/bin/env bash
# WK-03/WK-11: the worker writes Celery result rows and a 3.4.1 scheduler consumes them.
# - a normal task, a failed Airflow task and a retry leave the rows 3.4.1 leaves (A/B);
# - a workload that cannot call /run leaves a FAILURE row, not silence;
# - the 3.4.1 Celery backend reads the rows written by the Rust worker;
# - a Python scheduler repairs a queued TI from the Rust worker's FAILURE row (mixed fleet).
set -euo pipefail
trap 'echo "$0: line $LINENO failed: $BASH_COMMAND" >&2' ERR
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

BASE="http://localhost:8080"
TOKEN="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
HOME_DIR="$(mktemp -d)"
WORK="$HOME_DIR/work"
mkdir -p "$WORK" "$HOME_DIR/logs" "$HOME_DIR/home"
WORKER_PIDS=()
BROKEN_WORKER_PID=""

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
redis_cli() { $COMPOSE exec -T redis redis-cli -n 0 --raw "$@" < /dev/null | tr -d '\r'; }

die() {
  echo "$*" >&2
  for log in "$WORK"/worker-*.log; do
    [ -f "$log" ] && { echo "--- $log" >&2; tail -40 "$log" >&2; }
  done
  exit 1
}

cleanup() {
  status=$?
  for pid in ${WORKER_PIDS[@]+"${WORKER_PIDS[@]}"}; do kill "$pid" 2>/dev/null || true; done
  kill_own "target/debug/airflow-worker"
  kill_own "target/debug/airflow-scheduler"
  kill_own "target/debug/airflow-execution"
  rm -f dags/worker_results.py
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
  if [ "$status" = 0 ]; then rm -rf "$HOME_DIR"; else echo "logs kept in $HOME_DIR" >&2; fi
}
trap cleanup EXIT

submit() {
  local dag="$1" run="$2" logical="$3" code
  code=$(curl -sS -o /tmp/results-submit.json -w '%{http_code}' -X POST \
    -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$run\",\"logical_date\":\"$logical\"}" \
    "$BASE/api/v2/dags/$dag/dagRuns")
  case "$code" in
    200|201) ;;
    *) die "cannot create $dag/$run ($code): $(cat /tmp/results-submit.json)" ;;
  esac
}

wait_run() {
  local dag="$1" run="$2" state=""
  for _ in $(seq 1 240); do
    state=$(psql_q "select coalesce(state, '') from dag_run where dag_id = '$dag' and run_id = '$run'")
    case "$state" in success|failed) return 0 ;; esac
    sleep 1
  done
  echo "$dag/$run did not finish (state=${state:-missing}); tasks:" >&2
  psql_q "select task_id || ' try=' || try_number || ' ' || coalesce(state, 'null')
            from task_instance where dag_id = '$dag' and run_id = '$run'
           order by task_id, try_number" >&2 || true
  return 1
}

# The task reports success before Celery stores its result row: wait for the rows of a
# finished run. The caller still compares whatever is there when the wait ends.
wait_results() {
  for _ in $(seq 1 60); do
    case "$(dump "$1")" in *done=false* | *done=none*) sleep 1 ;; *) return 0 ;; esac
  done
}

# One line per attempt: the TI state and what the Celery row says about it.
dump() {
  local run="$1"
  psql_q "select ti.task_id || ' try=' || ti.try_number
                 || ' ti=' || coalesce(ti.state, 'null')
                 || ' work=' || coalesce(ti.working_set::text, 'null')
                 || ' celery=' || coalesce(c.status, 'none')
                 || ' done=' || coalesce((c.date_done is not null)::text, 'none')
                 || ' tb=' || coalesce((c.traceback is not null)::text, 'none')
            from task_instance ti
            left join celery_taskmeta c on c.task_id = ti.external_executor_id
           where ti.dag_id = 'worker_results' and ti.run_id = '$run'
           order by ti.task_id, ti.try_number"
}

# The row of a task that never reached /run, joined to its TI.
no_api_row() {
  local run="$1"
  psql_q "select coalesce(c.status, 'none') || ' done=' || coalesce((c.date_done is not null)::text, 'none')
                 || ' tb=' || coalesce((c.traceback is not null)::text, 'none')
                 || ' ti=' || coalesce(ti.state, 'null')
            from task_instance ti
            left join celery_taskmeta c on c.task_id = ti.external_executor_id
           where ti.dag_id = 'worker_results_no_api' and ti.run_id = '$run'"
}

worker_env() {
  local api="$1"
  shift
  # exec, so that $! is the worker and stop_broken_worker stops it, not only a subshell.
  exec env -u RUST_WORKER_QUEUE AIRFLOW_HOME="$HOME_DIR/home" \
    AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" \
    AIRFLOW__LOGGING__BASE_LOG_FOLDER="$HOME_DIR/logs" \
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg://airflow:airflow@localhost:15432/airflow" \
    AIRFLOW__CORE__EXECUTION_API_SERVER_URL="$api" \
    RUST_WORKER_PYTHON="$PWD/.venv/bin/python" \
    RUST_WORKER_EXECUTION_URL="$api" \
    RUST_WORKER_CONCURRENCY=2 \
    "$@"
}

start_broken_worker() {
  local api="$1" log="${2:-$WORK/worker-broken.log}"
  worker_env "$api" \
    AIRFLOW__WORKERS__EXECUTION_API_TIMEOUT=1 \
    AIRFLOW__WORKERS__EXECUTION_API_RETRIES=1 \
    AIRFLOW__WORKERS__EXECUTION_API_RETRY_WAIT_MIN=0.2 \
    AIRFLOW__WORKERS__EXECUTION_API_RETRY_WAIT_MAX=0.2 \
    target/debug/airflow-worker -q results_no_api > "$log" 2>&1 &
  BROKEN_WORKER_PID=$!
}

stop_broken_worker() {
  if [ -n "$BROKEN_WORKER_PID" ]; then
    # Wait for the warm shutdown: a still-draining worker would consume the next phase's
    # messages and write into the previous log.
    kill "$BROKEN_WORKER_PID" 2>/dev/null || true
    wait "$BROKEN_WORKER_PID" 2>/dev/null || true
  fi
  BROKEN_WORKER_PID=""
}

# After every db-reset the Dag rows come from the seed template: wait for the fixture Dags to
# be parsed again and unpause them before a run is triggered.
wait_dags() {
  for _ in $(seq 1 120); do
    [ "$(psql_q "select count(*) from dag where dag_id in ('worker_results', 'worker_results_no_api')")" = "2" ] && break
    sleep 2
  done
  [ "$(psql_q "select count(*) from dag where dag_id in ('worker_results', 'worker_results_no_api')")" = "2" ] ||
    die "the dag-processor did not pick up the results fixtures"
  psql_q "update dag set is_paused = false where dag_id like 'worker_results%'" >/dev/null
}

cp harness/worker/fixtures/results.py dags/worker_results.py
sh scripts/db-reset.sh >/dev/null
wait_dags

$COMPOSE stop airflow-scheduler airflow-worker >/dev/null 2>&1 || true
kill_own "target/debug/airflow-scheduler"
kill_own "target/debug/airflow-execution"
kill_own "target/debug/airflow-worker"
(sh scripts/run-rust-execution.sh > /tmp/worker-results-execution.log 2>&1 &)
for _ in $(seq 1 30); do
  code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18093/execution/health || true)
  [ "$code" = "200" ] && break
  sleep 1
done
[ "$code" = "200" ] || die "the native Execution API did not start"
(sh scripts/run-rust-scheduler.sh > /tmp/worker-results-scheduler.log 2>&1 &)
sleep 2
redis_cli DEL default results_no_api unacked unacked_index unacked_mutex >/dev/null

# 1. The Rust stack: rows for a normal task, a failed task and a retry.
worker_env "http://localhost:18093/execution/" target/debug/airflow-worker \
  > "$WORK/worker-1.log" 2>&1 &
WORKER_PIDS+=("$!")
submit worker_results results_ab 2026-11-19T00:00:00Z
wait_run worker_results results_ab || die "worker_results did not finish"
wait_results results_ab
RUST_DUMP="$(dump results_ab)"
EXPECTED="broken try=1 ti=failed work=true celery=SUCCESS done=true tb=false
ok try=1 ti=success work=true celery=SUCCESS done=true tb=false
retry try=1 ti=failed work=null celery=SUCCESS done=true tb=false
retry try=2 ti=success work=true celery=SUCCESS done=true tb=false"
[ "$RUST_DUMP" = "$EXPECTED" ] || die "unexpected result rows:
$RUST_DUMP"

# 2. A workload that cannot call /run leaves a FAILURE row, and the scheduler repairs the
# attempt from it: a real worker row, no injected one.
submit worker_results_no_api no_api_rust 2026-11-19T00:00:00Z
start_broken_worker "http://127.0.0.1:1/execution/"
for _ in $(seq 1 180); do
  case "$(no_api_row no_api_rust)" in "FAILURE done=true tb=true ti=failed") break ;; esac
  sleep 1
done
ROW="$(no_api_row no_api_rust)"
case "$ROW" in
  "FAILURE done=true tb=true ti=failed") ;;
  *) die "the pre-/run failure row is '$ROW' (want FAILURE done=true tb=true ti=failed)" ;;
esac
[ "$(psql_q "select count(*) from log where event='state mismatch' and dag_id='worker_results_no_api' and run_id='no_api_rust'")" = "1" ] ||
  die "the scheduler did not log the state mismatch of the pre-/run failure"
stop_broken_worker

# 2b. The database is unreachable while the slot waits: the task still ends, is acked, and
# only one line is logged (the second write is dropped during the cooldown instead of timing
# out). Same worker behavior as a stopped server, without stopping the shared one.
redis_cli DEL results_no_api >/dev/null
submit worker_results_no_api no_api_db_down_1 2026-11-19T02:00:00Z
submit worker_results_no_api no_api_db_down_2 2026-11-19T02:01:00Z
for _ in $(seq 1 120); do
  [ "$(redis_cli LLEN results_no_api || echo 0)" = "2" ] && break
  sleep 1
done
[ "$(redis_cli LLEN results_no_api || echo 0)" = "2" ] ||
  die "the scheduler did not publish the database-down workloads (LLEN=$(redis_cli LLEN results_no_api || echo '?'))"
DOWN_LOG="$WORK/worker-db-down.log"
worker_env "http://127.0.0.1:1/execution/" \
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg://airflow:airflow@127.0.0.1:1/airflow" \
  AIRFLOW__WORKERS__EXECUTION_API_TIMEOUT=1 \
  AIRFLOW__WORKERS__EXECUTION_API_RETRIES=1 \
  AIRFLOW__WORKERS__EXECUTION_API_RETRY_WAIT_MIN=0.2 \
  AIRFLOW__WORKERS__EXECUTION_API_RETRY_WAIT_MAX=0.2 \
  target/debug/airflow-worker -q results_no_api > "$DOWN_LOG" 2>&1 &
BROKEN_WORKER_PID=$!
# Both deliveries given up first: before that, a requeue moves a message between the two reads
# below and both can read 0.
for _ in $(seq 1 300); do
  [ "$(grep -c 'giving up after' "$DOWN_LOG" || true)" = "2" ] &&
    [ "$(redis_cli LLEN results_no_api || echo 1)" = "0" ] && [ "$(redis_cli HLEN unacked || echo 1)" = "0" ] && break
  sleep 1
done
[ "$(redis_cli LLEN results_no_api || echo 1)" = "0" ] || die "the database-down deliveries were not consumed"
[ "$(redis_cli HLEN unacked || echo 1)" = "0" ] || die "the database-down deliveries were not acked"
for _ in $(seq 1 60); do
  [ "$(grep -c -E "cannot store the Celery result|storing the Celery result timed out" "$DOWN_LOG" || true)" -ge 1 ] && break
  sleep 1
done
sleep 2
[ "$(grep -c -E "cannot store the Celery result|storing the Celery result timed out" "$DOWN_LOG" || true)" = "1" ] ||
  die "expected exactly one result-backend error line, got:
$(grep -E "cannot store the Celery result|storing the Celery result timed out" "$DOWN_LOG" || true)"
stop_broken_worker

# 3. The 3.4.1 Celery backend reads the Rust worker's rows (pickle, states).
IDS="$(psql_q "select external_executor_id from task_instance
                where dag_id = 'worker_results' and external_executor_id is not null
                order by task_id, try_number")"
# In the 3.4.1 container, not the checkout's venv: it is the reference Celery backend.
$COMPOSE exec -T airflow-apiserver python - "$IDS" "$(cat harness/worker/fixtures/celery-pickle.hex)" <<'PY'
import pickle, sys
from airflow.providers.celery.executors.celery_executor_utils import _get_celery_app
from celery.result import AsyncResult

app = _get_celery_app()
ids = sys.argv[1].split()
assert len(ids) == 4, ids
states = [AsyncResult(task_id, app=app).state for task_id in ids]
assert states == ["SUCCESS"] * 4, states
# The shared fixture: every pickle form the Rust encoder produces, including non-ASCII
# and a message longer than 255 bytes.
fixture = dict(line.split("=", 1) for line in sys.argv[2].splitlines())
started = pickle.loads(bytes.fromhex(fixture["started"]))
failure = pickle.loads(bytes.fromhex(fixture["failure"]))
assert started == {"pid": 4321, "hostname": "celery@worker"}, started
assert failure["exc_type"] == "RuntimeError", failure
assert failure["exc_module"] == "builtins", failure
assert failure["exc_message"][0].startswith("módulo não encontrado"), failure["exc_message"][0][:40]
assert len(failure["exc_message"][0]) > 255, len(failure["exc_message"][0])
print("celery backend reads the rows")
PY

# 4. Mixed fleet: the Python scheduler repairs a queued TI from the Rust worker's FAILURE row.
kill_own "target/debug/airflow-scheduler"
$COMPOSE start airflow-scheduler >/dev/null
sleep 3
submit worker_results_no_api no_api_mixed 2026-11-19T01:00:00Z
start_broken_worker "http://127.0.0.1:1/execution/"
for _ in $(seq 1 180); do
  state=$(psql_q "select coalesce(state, '') from task_instance where dag_id='worker_results_no_api' and run_id='no_api_mixed'")
  case "$state" in failed|up_for_retry) break ;; esac
  sleep 1
done
[ "$state" = "failed" ] || die "the 3.4.1 scheduler did not consume the Rust FAILURE row (state=$state, row: $(no_api_row no_api_mixed))
$($COMPOSE logs --tail 15 airflow-scheduler 2>&1)"
stop_broken_worker
for pid in ${WORKER_PIDS[@]+"${WORKER_PIDS[@]}"}; do
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
done
WORKER_PIDS=()
kill_own "target/debug/airflow-worker"

# 5. A/B: the same DAG on the pure 3.4.1 stack writes the same rows.
sh scripts/db-reset.sh >/dev/null
$COMPOSE start airflow-worker >/dev/null
for _ in $(seq 1 60); do
  [ "$(docker inspect -f '{{.State.Health.Status}}' airflow-original-airflow-worker-1 2>/dev/null)" = "healthy" ] && break
  sleep 2
done
wait_dags
redis_cli DEL default results_no_api unacked unacked_index unacked_mutex >/dev/null
submit worker_results results_ab 2026-11-19T00:00:00Z
wait_run worker_results results_ab || die "the reference run did not finish"
wait_results results_ab
REF_DUMP="$(dump results_ab)"
[ "$RUST_DUMP" = "$REF_DUMP" ] || die "the reference rows differ:
rust:
$RUST_DUMP
reference:
$REF_DUMP"

echo "results: ok"
