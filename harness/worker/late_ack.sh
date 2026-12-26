#!/usr/bin/env bash
# WK-02/WK-11 late ack: kombu-compatible unacked tracking and visibility restore. A worker
# SIGKILLed with a task in flight, and a message left popped-but-not-started, both come back; a
# redelivery for a running or finished task instance is discarded instead of run twice; a broker
# that refuses publishes is retried and fails the TI instead of aborting the scheduler loop.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

BASE="http://localhost:8080"
TOKEN="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
HOME_DIR="$(mktemp -d)"
WORK="$HOME_DIR/work"
mkdir -p "$WORK" "$HOME_DIR/logs" "$HOME_DIR/home"
SIDE_EFFECT="$PWD/logs/late_ack_side_effects.txt"
WORKER_LOG="$WORK/worker-1.log"
VISIBILITY=2
WORKER_PIDS=()

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
redis_cli() { $COMPOSE exec -T redis redis-cli -n 0 --raw "$@" < /dev/null | tr -d '\r'; }

cleanup() {
  status=$?
  # macOS bash 3.2 errors on "${arr[@]}" when the array is empty under `set -u`.
  for pid in ${WORKER_PIDS[@]+"${WORKER_PIDS[@]}"}; do kill "$pid" 2>/dev/null || true; done
  kill_own "target/debug/airflow-worker"
  kill_own "target/debug/airflow-scheduler"
  kill_own "target/debug/airflow-execution"
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
  if [ "$status" = 0 ]; then
    rm -rf "$HOME_DIR"
  else
    # The workflow uploads every /tmp/*.log and *.txt, so all of them travel with the artifact.
    for log in "$WORK"/worker-*.log; do
      [ -f "$log" ] && cp "$log" "/tmp/late-ack-$(basename "$log")" 2>/dev/null || true
    done
    cp "$SIDE_EFFECT" /tmp/late-ack-side-effects.txt 2>/dev/null || true
    echo "a case failed: the worker and task logs are kept in $HOME_DIR" >&2
  fi
  rm -f dags/late_ack.py "$SIDE_EFFECT"
}
trap cleanup EXIT

cp harness/worker/fixtures/late_ack.py dags/late_ack.py
rm -f "$SIDE_EFFECT"
sh scripts/db-reset.sh >/dev/null
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from dag where dag_id in ('late_ack_kill','late_ack_restore','late_ack_duplicate','late_ack_many','late_ack_retry')")" = "5" ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from dag where dag_id in ('late_ack_kill','late_ack_restore','late_ack_duplicate','late_ack_many','late_ack_retry')")" = "5" ] || {
  echo "the dag-processor did not pick up the late-ack fixtures" >&2
  exit 1
}
psql_q "update dag set is_paused=false where dag_id like 'late_ack%'" >/dev/null

$COMPOSE stop airflow-scheduler airflow-worker >/dev/null 2>&1 || true
kill_own "target/debug/airflow-scheduler"
kill_own "target/debug/airflow-execution"
kill_own "target/debug/airflow-worker"
(sh scripts/run-rust-execution.sh > /tmp/late-ack-execution.log 2>&1 &)
for _ in $(seq 1 30); do
  code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18093/execution/health || true)
  [ "$code" = "200" ] && break
  sleep 1
done
[ "$code" = "200" ] || { echo "the native Execution API did not start" >&2; exit 1; }
(sh scripts/run-rust-scheduler.sh > /tmp/late-ack-scheduler.log 2>&1 &)
sleep 2

redis_cli DEL default unacked unacked_index unacked_mutex >/dev/null

submit() {
  local dag="$1" run="$2" logical="$3"
  curl -sS -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$run\",\"logical_date\":\"$logical\"}" \
    "$BASE/api/v2/dags/$dag/dagRuns"
}

wait_run() {
  local dag="$1" run="$2" expected="$3" state=""
  for _ in $(seq 1 180); do
    state=$(psql_q "select coalesce(state, '') from dag_run where dag_id = '$dag' and run_id = '$run'")
    [ "$state" = "$expected" ] && return 0
    sleep 1
  done
  echo "$dag/$run did not reach $expected (state=${state:-missing})" >&2
  tail -40 "$WORKER_LOG" >&2 || true
  return 1
}

STARTED=0
start_worker() {
  local sleep_for="${1:-0}" concurrency="${2:-2}"
  STARTED=$((STARTED + 1))
  WORKER_LOG="$WORK/worker-$STARTED.log"
  env AIRFLOW_HOME="$HOME_DIR/home" \
    AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" \
    AIRFLOW__LOGGING__BASE_LOG_FOLDER="$HOME_DIR/logs" \
    AIRFLOW__CORE__EXECUTION_API_SERVER_URL="http://localhost:18093/execution/" \
    AIRFLOW__CELERY_BROKER_TRANSPORT_OPTIONS__VISIBILITY_TIMEOUT="$VISIBILITY" \
    RUST_WORKER_PYTHON="$PWD/.venv/bin/python" \
    RUST_WORKER_EXECUTION_URL="http://localhost:18093/execution/" \
    RUST_WORKER_CONCURRENCY="$concurrency" \
    LATE_ACK_FILE="$SIDE_EFFECT" LATE_ACK_SLEEP="$sleep_for" \
    target/debug/airflow-worker > "$WORKER_LOG" 2>&1 &
  LAST_WORKER_PID=$!
  WORKER_PIDS+=("$LAST_WORKER_PID")
  sleep 2
}

stop_worker() {
  kill_own "target/debug/airflow-worker"
  for _ in $(seq 1 100); do
    pgrep -f "target/debug/airflow-worker" >/dev/null || return 0
    sleep 0.1
  done
  # Never go on in silence: a worker that survived keeps popping messages from the queue.
  echo "a worker is still alive 10 s after SIGTERM:" >&2
  for pid in $(pgrep -f "target/debug/airflow-worker"); do
    ps -o pid,ppid,stat,etime,command -p "$pid" >&2 || true
    echo "  cwd: $(readlink "/proc/$pid/cwd" 2>/dev/null || lsof -a -p "$pid" -d cwd -Fn 2>/dev/null | sed -n 's/^n//p')" >&2
  done
  tail -20 "$WORKER_LOG" >&2 || true
  return 1
}

# How many times the task of a given run wrote its line (the fixture writes tag:run_id).
ran() { grep -c "^$1:$2$" "$SIDE_EFFECT" || true; }

wait_unacked_empty() {
  for _ in $(seq 1 120); do
    [ "$(redis_cli HLEN unacked)" = "0" ] && [ "$(redis_cli LLEN default)" = "0" ] && return 0
    sleep 1
  done
  echo "unacked/default did not drain" >&2
  redis_cli HKEYS unacked >&2 || true
  return 1
}

# Pop a published frame off the queue and leave it in kombu's unacked hash, exactly as a worker
# killed between BRPOP and the task start would. Prints the frame.
park_unacked() {
  local dag="$1" run="$2" logical="$3" frame tag payload score
  submit "$dag" "$run" "$logical"
  for _ in $(seq 1 60); do
    [ "$(redis_cli LLEN default)" = "1" ] && break
    sleep 1
  done
  frame=$(redis_cli LINDEX default 0)
  if [ -z "$frame" ]; then
    echo "no message to park after 60 s: default=$(redis_cli LLEN default) unacked=$(redis_cli HLEN unacked)" >&2
    pids=$(pgrep -f "target/debug/airflow-worker" || true)
    [ -z "$pids" ] || ps -o pid,ppid,stat,etime,command -p "$(echo $pids | tr ' ' ,)" >&2 || true
    tail -20 "$WORKER_LOG" >&2 || true
    return 1
  fi
  redis_cli LPOP default >/dev/null
  tag=$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["properties"]["delivery_tag"])' "$frame")
  payload=$(python3 -c 'import json,sys; m=json.loads(sys.argv[1]); i=m["properties"]["delivery_info"]; print(json.dumps([m, i["exchange"], i["routing_key"]]))' "$frame")
  score=$(python3 -c 'import time; print(time.time()-100)')
  # Payload before index: the restore scan reads the index, so it can never see a tag
  # with no payload.
  redis_cli HSET unacked "$tag" "$payload" >/dev/null
  redis_cli ZADD unacked_index "$score" "$tag" >/dev/null
  printf '%s' "$frame"
}

# 1. Popped but not started: the Rust worker restores the parked message and runs it once.
park_unacked late_ack_restore restore_1 2026-11-19T00:00:00Z >/dev/null
start_worker
wait_run late_ack_restore restore_1 success
[ "$(ran restore restore_1)" = "1" ] || { echo "restored task did not run exactly once" >&2; cat "$SIDE_EFFECT" >&2 || true; exit 1; }
wait_unacked_empty

# 1b. The same parked entry restored by kombu's own restore path (a Python worker's code).
stop_worker
park_unacked late_ack_restore restore_2 2026-11-20T00:00:00Z >/dev/null
.venv/bin/python - <<'PY'
from kombu import Connection
with Connection("redis://localhost:16379/0") as connection:
    channel = connection.channel()
    channel.qos.visibility_timeout = 1
    channel.qos.restore_visible()
PY
[ "$(redis_cli LLEN default)" = "1" ] || { echo "kombu did not restore the parked message" >&2; exit 1; }
start_worker
wait_run late_ack_restore restore_2 success
[ "$(ran restore restore_2)" = "1" ] || { echo "kombu-restored task did not run exactly once" >&2; cat "$SIDE_EFFECT" >&2 || true; exit 1; }
wait_unacked_empty

# 2. SIGKILL with a task in flight: the unacked entry survives the process and is restored after
# the visibility timeout; the redelivery is ignored, never run twice.
stop_worker
start_worker 8 1
submit late_ack_kill kill_1 2026-11-19T00:00:00Z
for _ in $(seq 1 120); do
  [ "$(redis_cli HLEN unacked)" = "1" ] && break
  sleep 0.5
done
[ "$(redis_cli HLEN unacked)" = "1" ] || { echo "the running task was not tracked in unacked" >&2; exit 1; }
tag=$(redis_cli HKEYS unacked)
# The entry is kombu's own: [message, exchange, routing_key], keyed by the message's tag.
.venv/bin/python - "$tag" <<'PY'
import json, sys, redis
entry = redis.Redis(host="localhost", port=16379).hget("unacked", sys.argv[1])
message, exchange, routing_key = json.loads(entry)
assert message["properties"]["delivery_tag"] == sys.argv[1], "tag"
assert exchange == "", exchange
assert routing_key == "default", routing_key
PY
pid=$(pgrep -f "target/debug/airflow-worker" | head -1)
kill -9 "$pid"
sleep 1
[ "$(redis_cli HLEN unacked)" = "1" ] || { echo "SIGKILL removed the unacked entry" >&2; exit 1; }
start_worker
wait_unacked_empty
for _ in $(seq 1 60); do
  [ "$(ran kill kill_1)" = "1" ] && break
  sleep 1
done
[ "$(ran kill kill_1)" = "1" ] || { echo "the in-flight task did not end exactly once" >&2; cat "$SIDE_EFFECT" >&2 || true; exit 1; }

# 2b. The worker's Redis connections die during a long task: the ack reconnects instead of
# leaving the message unacked for the visibility timeout.
stop_worker
start_worker 5 1
submit late_ack_kill kill_2 2026-11-21T00:00:00Z
for _ in $(seq 1 120); do
  [ "$(redis_cli HLEN unacked)" = "1" ] && break
  sleep 0.5
done
[ "$(redis_cli HLEN unacked)" = "1" ] || { echo "the running task was not tracked in unacked" >&2; exit 1; }
redis_cli CLIENT KILL TYPE normal >/dev/null || true
wait_unacked_empty
[ "$(ran kill kill_2)" = "1" ] || { echo "the task did not end exactly once after the reconnect" >&2; cat "$SIDE_EFFECT" >&2 || true; exit 1; }

# 3. A redelivery for a finished task instance is discarded, not run again.
stop_worker
frame=$(park_unacked late_ack_duplicate duplicate_1 2026-11-19T00:00:00Z)
start_worker
wait_run late_ack_duplicate duplicate_1 success
count=$(grep -c duplicate "$SIDE_EFFECT" || true)
redis_cli RPUSH default "$frame" >/dev/null
wait_unacked_empty
[ "$(grep -c duplicate "$SIDE_EFFECT" || true)" = "$count" ] || { echo "a redelivery ran the task twice" >&2; exit 1; }
# A publish timeout can mean the message WAS delivered: the late duplicate of a failed TI is
# refused by /run and acked, never run.
psql_q "update task_instance set state='failed' where dag_id='late_ack_duplicate' and run_id='duplicate_1'" >/dev/null
redis_cli RPUSH default "$frame" >/dev/null
wait_unacked_empty
[ "$(grep -c duplicate "$SIDE_EFFECT" || true)" = "$count" ] || { echo "a failed TI ran from a late duplicate" >&2; exit 1; }

# 4. SIGTERM with a message arriving: the popped message is put back (a restore, not an ack), so
# it runs exactly once after the restart and unacked ends empty.
stop_worker
submit late_ack_kill shutdown_late 2026-11-23T00:00:00Z
for _ in $(seq 1 60); do
  [ "$(redis_cli LLEN default)" = "1" ] && break
  sleep 1
done
frame=$(redis_cli LPOP default)
[ -n "$frame" ] || { echo "no published message to hold" >&2; exit 1; }
tag=$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["properties"]["delivery_tag"])' "$frame")
# Redelivered flags of the held message if it is back in the queue (one line, or none).
held_states() {
  local index=0 length
  length=$(redis_cli LLEN default)
  while [ "$index" -lt "$length" ]; do
    redis_cli LINDEX default "$index" | python3 -c 'import json,sys
text = sys.stdin.read()
if text:
    m = json.loads(text)
    if m["properties"]["delivery_tag"] == sys.argv[1]:
        print(m["headers"].get("redelivered", False))' "$tag"
    index=$((index + 1))
  done
}
restored=false
for attempt in 1 2 3; do
  # A long running task keeps the worker alive after the signal, so the idle slot is still
  # blocked in BRPOP when the held frame is pushed: it pops the message while shutting down,
  # the path that must restore instead of ack. The push is right after the signal; if the
  # BRPOP had just timed out (1 s) the frame stays queued and the attempt repeats.
  start_worker 30 2
  submit late_ack_kill "shutdown_slow_$attempt" "2026-11-2$((attempt + 3))T00:00:00Z"
  for _ in $(seq 1 120); do
    [ "$(psql_q "select state from task_instance where dag_id='late_ack_kill' and run_id='shutdown_slow_$attempt'")" = "running" ] && break
    sleep 0.5
  done
  [ "$(psql_q "select state from task_instance where dag_id='late_ack_kill' and run_id='shutdown_slow_$attempt'")" = "running" ] || { echo "the slow task did not start" >&2; exit 1; }
  kill -TERM "$LAST_WORKER_PID"
  redis_cli RPUSH default "$frame" >/dev/null
  wait "$LAST_WORKER_PID" 2>/dev/null || true
  states=$(held_states)
  if [ "$(echo "$states" | grep -c "^True$")" -ge 1 ]; then
    restored=true
    break
  fi
  [ -n "$states" ] || { echo "the message popped during the shutdown was lost" >&2; exit 1; }
  redis_cli LREM default 1 "$frame" >/dev/null
done
[ "$restored" = true ] || { echo "the shutdown pop was never exercised" >&2; exit 1; }
start_worker
wait_run late_ack_kill shutdown_late success
# The warm shutdown lets each slow task finish, so every started attempt ran exactly once.
for n in $(seq 1 "$attempt"); do
  [ "$(ran kill "shutdown_slow_$n")" = "1" ] || { echo "the slow task of attempt $n did not run exactly once" >&2; cat "$SIDE_EFFECT" >&2 || true; exit 1; }
done
[ "$(ran kill shutdown_late)" = "1" ] || { echo "the shutdown task did not run exactly once" >&2; cat "$SIDE_EFFECT" >&2 || true; exit 1; }
wait_unacked_empty

# 5. A broker that refuses publishes follows handle_failure: a retries=0 task is failed, a
# retries=1 task becomes up_for_retry (not failed), and the scheduler loop survives.
stop_worker
kill_own "target/debug/airflow-scheduler"
(RUST_SCHEDULER_REDIS_URL=redis://127.0.0.1:1/0 sh scripts/run-rust-scheduler.sh > /tmp/late-ack-scheduler-down.log 2>&1 &)
sleep 2
submit late_ack_many many_down 2026-11-19T00:00:00Z
submit late_ack_retry retry_down 2026-11-19T00:00:00Z
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from task_instance where dag_id='late_ack_many' and run_id='many_down' and state='failed'")" = "6" ] \
    && [ "$(psql_q "select count(*) from task_instance where dag_id='late_ack_retry' and run_id='retry_down' and state='up_for_retry' and working_set")" = "1" ] && break
  sleep 1
done
[ "$(psql_q "select count(*) from task_instance where dag_id='late_ack_many' and run_id='many_down' and state='failed'")" = "6" ] || {
  echo "a refused publish did not fail the queued task instances" >&2
  tail -20 /tmp/late-ack-scheduler-down.log >&2
  exit 1
}
[ "$(psql_q "select count(*) from task_instance where dag_id='late_ack_retry' and run_id='retry_down' and state='up_for_retry' and working_set and try_number = 2")" = "1" ] || {
  echo "a refused publish did not open a retry for a task with retries left" >&2
  tail -20 /tmp/late-ack-scheduler-down.log >&2
  exit 1
}
pgrep -f "target/debug/airflow-scheduler" >/dev/null || { echo "the scheduler loop died on a publish error" >&2; exit 1; }

echo "LATE ACK MATCHES"
