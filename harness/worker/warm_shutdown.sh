#!/usr/bin/env bash
# W5/WK-07 warm shutdown: the first SIGTERM stops taking work and lets running tasks finish
# (Celery warm shutdown, exit EX_OK); a second signal or SIGQUIT is the cold shutdown that
# signals the task group (on_kill), waits killed_task_cleanup_time and then SIGKILLs.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
BASE="http://localhost:8080"
TOKEN="$(cat .dev-token)"
HOME_DIR="$(mktemp -d)"
WORK="$HOME_DIR/work"
mkdir -p "$WORK" "$HOME_DIR/logs" "$HOME_DIR/home"
ON_KILL="$WORK/on-kill.txt"
STARTED="$WORK/started.txt"
WORKER_LOG="$WORK/worker.log"
WORKER_PID=""

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
redis_cli() { $COMPOSE exec -T redis redis-cli -n 0 --raw "$@" < /dev/null | tr -d '\r'; }

cleanup() {
  status=$?
  kill_own "target/debug/airflow-worker"
  kill_own "target/debug/airflow-scheduler"
  [ -z "${EXECUTION_PIDS:-}" ] || kill -CONT $EXECUTION_PIDS 2>/dev/null || true
  kill_own "target/debug/airflow-execution"
  rm -f dags/warm_shutdown.py
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
  if [ "$status" = 0 ]; then
    rm -rf "$HOME_DIR"
  else
    echo "a case failed: the worker and task logs are kept in $HOME_DIR" >&2
  fi
}
trap cleanup EXIT

cp harness/worker/fixtures/warm_shutdown.py dags/warm_shutdown.py
sh scripts/db-reset.sh >/dev/null
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from dag where dag_id in ('warm_shutdown_finish','warm_shutdown_kill')")" = "2" ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from dag where dag_id in ('warm_shutdown_finish','warm_shutdown_kill')")" = "2" ] || {
  echo "the dag-processor did not pick up the warm-shutdown fixtures" >&2
  exit 1
}
psql_q "update dag set is_paused=false where dag_id like 'warm_shutdown%'" >/dev/null

$COMPOSE stop airflow-scheduler airflow-worker >/dev/null 2>&1 || true
kill_own "target/debug/airflow-scheduler"
kill_own "target/debug/airflow-execution"
kill_own "target/debug/airflow-worker"
(sh scripts/run-rust-execution.sh > /tmp/warm-shutdown-execution.log 2>&1 &)
for _ in $(seq 1 30); do
  code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18093/execution/health || true)
  [ "$code" = "200" ] && break
  sleep 1
done
[ "$code" = "200" ] || { echo "the native Execution API did not start" >&2; exit 1; }
(sh scripts/run-rust-scheduler.sh > /tmp/warm-shutdown-scheduler.log 2>&1 &)
sleep 2

start_worker() {
  # Job control gives the worker its own process group, so the harness can send the group the
  # same SIGINT a terminal Ctrl-C would.
  set -m
  env AIRFLOW_HOME="$HOME_DIR/home" \
    AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" \
    AIRFLOW__LOGGING__BASE_LOG_FOLDER="$HOME_DIR/logs" \
    AIRFLOW__CORE__EXECUTION_API_SERVER_URL="http://localhost:18093/execution/" \
    AIRFLOW__CORE__KILLED_TASK_CLEANUP_TIME=5 \
    RUST_WORKER_PYTHON="$PWD/.venv/bin/python" \
    RUST_WORKER_EXECUTION_URL="http://localhost:18093/execution/" \
    RUST_WORKER_CONCURRENCY=2 \
    WARM_SHUTDOWN_ON_KILL="$ON_KILL" WARM_SHUTDOWN_STARTED="$STARTED" \
    target/debug/airflow-worker > "$WORKER_LOG" 2>&1 &
  WORKER_PID=$!
  set +m
  sleep 2
}

trigger_run() {
  local dag="$1" run="$2" logical="${3:-2026-11-19T00:00:00Z}"
  curl -sS -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$run\",\"logical_date\":\"$logical\"}" \
    "$BASE/api/v2/dags/$dag/dagRuns"
}

wait_state() {
  local dag="$1" run="$2" expected="$3" state=""
  for _ in $(seq 1 120); do
    state=$(psql_q "select coalesce(state, '') from task_instance where dag_id='$dag' and run_id='$run'")
    [ "$state" = "$expected" ] && return 0
    sleep 0.5
  done
  echo "$dag/$run did not reach $expected (state=${state:-missing})" >&2
  tail -40 "$WORKER_LOG" >&2 || true
  return 1
}

wait_started() {
  for _ in $(seq 1 60); do
    [ -s "$STARTED" ] && return 0
    sleep 0.5
  done
  echo "the task never started" >&2
  tail -40 "$WORKER_LOG" >&2 || true
  return 1
}

wait_exit() {
  local timeout="${1:-30}"
  for _ in $(seq 1 $((timeout * 10))); do
    kill -0 "$WORKER_PID" 2>/dev/null || return 0
    case "$(ps -o stat= -p "$WORKER_PID" 2>/dev/null || true)" in
      *Z*) return 0 ;;
    esac
    sleep 0.1
  done
  echo "the worker did not exit" >&2
  tail -40 "$WORKER_LOG" >&2 || true
  return 1
}


# 1. Idle worker: one SIGTERM is a warm shutdown that exits at once with Celery's EX_OK.
start_worker
kill -TERM "$WORKER_PID"
wait_exit 15
code=0; wait "$WORKER_PID" || code=$?
[ "$code" = "0" ] || { echo "an idle warm shutdown did not exit 0" >&2; exit 1; }
grep -q "warm shutdown" "$WORKER_LOG" || { echo "no warm shutdown was logged" >&2; exit 1; }

# 2. Ctrl-C sends SIGINT to the whole foreground group: the worker starts a warm shutdown, while
# its runtime (the bridges and the zygote, which runs in its own process group) and the running
# task survive, so the task still succeeds.
start_worker
trigger_run warm_shutdown_finish int_1 2026-11-18T00:00:00Z
wait_state warm_shutdown_finish int_1 running
children=$(pgrep -P "$WORKER_PID" || true)
[ -n "$children" ] || { echo "the worker has no bridge children" >&2; exit 1; }
kill -INT -"$WORKER_PID"
sleep 1
kill -0 "$WORKER_PID" 2>/dev/null || { echo "SIGINT to the group killed the worker" >&2; exit 1; }
for child in $children; do
  kill -0 "$child" 2>/dev/null || { echo "SIGINT to the group killed worker child $child" >&2; exit 1; }
done
wait_state warm_shutdown_finish int_1 success
wait_exit 30
code=0; wait "$WORKER_PID" || code=$?
[ "$code" = "0" ] || { echo "group SIGINT did not end in a warm shutdown (0)" >&2; exit 1; }

# 3. In-flight task: SIGTERM stops new work but the task finishes and reports success.
start_worker
trigger_run warm_shutdown_finish finish_1
wait_state warm_shutdown_finish finish_1 running
kill -TERM "$WORKER_PID"
sleep 1
kill -0 "$WORKER_PID" 2>/dev/null || { echo "warm SIGTERM exited the worker with a task running" >&2; exit 1; }
wait_state warm_shutdown_finish finish_1 success
wait_exit 30
code=0; wait "$WORKER_PID" || code=$?
[ "$code" = "0" ] || { echo "a drained warm shutdown did not exit 0" >&2; exit 1; }

# 4/5. Cold shutdowns, repeated (`WARM_SHUTDOWN_COLD_REPEAT`, default 1): the second SIGTERM
# must exit 143 and SIGQUIT 131 every time, never 0 from a main that returned before the signal
# thread finished stopping the zygotes.
for repeat in $(seq 1 "${WARM_SHUTDOWN_COLD_REPEAT:-1}"); do
  # 4. Second signal: cold shutdown signals the task (on_kill), cleans up and exits 143.
  rm -f "$ON_KILL" "$STARTED"
  start_worker
  trigger_run warm_shutdown_kill "kill_term_${repeat}" "2026-12-01T00:$(printf %02d "$repeat"):00Z"
  wait_state warm_shutdown_kill "kill_term_${repeat}" running
  wait_started
  started=$(date +%s)
  kill -TERM "$WORKER_PID"
  sleep 0.5
  kill -TERM "$WORKER_PID"
  wait_exit 30
  elapsed=$(( $(date +%s) - started ))
  code=0; wait "$WORKER_PID" || code=$?
  [ "$code" = "143" ] || { echo "the second SIGTERM did not end in a cold shutdown (143), got $code" >&2; exit 1; }
  [ -s "$ON_KILL" ] || { echo "on_kill did not run on the cold shutdown" >&2; exit 1; }
  [ "$elapsed" -lt 20 ] || { echo "cold shutdown took ${elapsed}s with a 5s cleanup budget" >&2; exit 1; }

  # 5. SIGQUIT is the cold shutdown directly.
  rm -f "$ON_KILL" "$STARTED"
  start_worker
  trigger_run warm_shutdown_kill "kill_quit_${repeat}" "2026-12-01T01:$(printf %02d "$repeat"):00Z"
  wait_state warm_shutdown_kill "kill_quit_${repeat}" running
  wait_started
  kill -QUIT "$WORKER_PID"
  wait_exit 30
  code=0; wait "$WORKER_PID" || code=$?
  [ "$code" = "131" ] || { echo "SIGQUIT shutdown did not exit 131, got $code" >&2; exit 1; }
  [ -s "$ON_KILL" ] || { echo "on_kill did not run on SIGQUIT" >&2; exit 1; }
done

# 6/7. A cold shutdown waits for the slots' state reports, like Celery, and a message still held
# when the wait ends goes back to its queue (kombu restores unacked messages on close). The
# Execution API is frozen to make the report slow (6) or impossible (7).
EXECUTION_PIDS=$(pgrep -f "target/debug/airflow-execution")
cold_with_frozen_api() {
  local run="$1" logical="$2" frozen="$3"
  redis_cli DEL default unacked unacked_index unacked_mutex >/dev/null
  rm -f "$ON_KILL" "$STARTED"
  start_worker
  trigger_run warm_shutdown_kill "$run" "$logical"
  wait_state warm_shutdown_kill "$run" running
  wait_started
  kill -STOP $EXECUTION_PIDS
  kill -QUIT "$WORKER_PID"
  sleep "$frozen"
  kill -CONT $EXECUTION_PIDS
  wait_exit 30
  code=0; wait "$WORKER_PID" || code=$?
  [ "$code" = "131" ] || { echo "SIGQUIT shutdown did not exit 131, got $code" >&2; exit 1; }
  unacked=$(redis_cli HLEN unacked)
  [ "$unacked" = "0" ] || { echo "$run: the cold shutdown left $unacked message(s) unacked" >&2; exit 1; }
}

cold_with_frozen_api report_1 2026-12-02T00:00:00Z 8
state=$(psql_q "select state from task_instance where dag_id='warm_shutdown_kill' and run_id='report_1'")
[ "$state" != "running" ] || { echo "the cold shutdown exited before the state report" >&2; exit 1; }

cold_with_frozen_api restore_1 2026-12-02T01:00:00Z 30
queued=$(redis_cli LLEN default)
[ "$queued" = "1" ] || { echo "the unreported message is not back on its queue (length $queued)" >&2; exit 1; }
redis_cli DEL default >/dev/null

echo "WARM SHUTDOWN MATCHES"
