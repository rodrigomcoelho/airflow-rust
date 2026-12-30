#!/usr/bin/env bash
# A mixed fleet: a real Celery 3.4.1 worker and the native worker on one broker and one queue.
# Both get work, every task runs exactly once, a warm stop loses nothing, and the one limit of the
# hold list (ADR-131: Python workers never read it) is what the docs say it is.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

BASE="http://localhost:8080"
TOKEN="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
CELERY="celery --app airflow.providers.celery.executors.celery_executor.app"
HOME_DIR="$(mktemp -d)"
SIDE_EFFECT="$PWD/logs/mixed_queue.txt"
HOLD=$'default\x06\x16rust-hold'
HOLD_B=$'mixed_b\x06\x16rust-hold'
RUST_PID=""
SUBMITTED=0

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
redis_cli() { $COMPOSE exec -T redis redis-cli -n 0 --raw "$@" < /dev/null | tr -d '\r'; }
fail() {
  echo "$1" >&2
  tail -30 /tmp/mixed-queue-worker.log >&2 || true
  exit 1
}

cleanup() {
  [ -z "$RUST_PID" ] || kill "$RUST_PID" 2>/dev/null || true
  kill_own "target/debug/airflow-worker"
  kill_own "target/debug/airflow-scheduler"
  kill_own "target/debug/airflow-execution"
  rm -f dags/mixed_queue.py "$SIDE_EFFECT"
  # The restart drops the queue added to the Celery worker.
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
  $COMPOSE restart airflow-worker >/dev/null 2>&1 || true
  rm -rf "$HOME_DIR"
}
trap cleanup EXIT

wait_celery() {
  for _ in $(seq 1 60); do
    $COMPOSE exec -T airflow-worker sh -c "$CELERY inspect ping -d celery@\$HOSTNAME" >/dev/null 2>&1 && return 0
    sleep 2
  done
  fail "the Celery worker did not answer a ping"
}

start_rust() {
  env AIRFLOW_HOME="$HOME_DIR" \
    AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" \
    AIRFLOW__LOGGING__BASE_LOG_FOLDER="$HOME_DIR/logs" \
    AIRFLOW__CORE__EXECUTION_API_SERVER_URL="http://localhost:18093/execution/" \
    RUST_WORKER_PYTHON="$PWD/.venv/bin/python" \
    RUST_WORKER_EXECUTION_URL="http://localhost:18093/execution/" \
    RUST_WORKER_CONCURRENCY=1 \
    target/debug/airflow-worker -q "$1" >> /tmp/mixed-queue-worker.log 2>&1 &
  RUST_PID=$!
  sleep 2
}

stop_rust() {
  kill -TERM "$RUST_PID"
  wait "$RUST_PID" || fail "the native worker did not exit 0 on SIGTERM"
  RUST_PID=""
}

submit() {
  local dag="$1" run="$2"
  SUBMITTED=$((SUBMITTED + 1))
  curl -sSf -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$run\",\"logical_date\":\"$(printf '2026-11-19T%02d:%02d:00Z' $((SUBMITTED / 60)) $((SUBMITTED % 60)))\"}" \
    "$BASE/api/v2/dags/$dag/dagRuns"
}

# Every run whose id starts with the prefix succeeded and wrote exactly one line.
ran_once() {
  local prefix="$1" count="$2" state=""
  for _ in $(seq 1 240); do
    state=$(psql_q "select count(*) from dag_run where run_id like '${prefix}\_%' and state = 'success'")
    [ "$state" = "$count" ] && break
    sleep 1
  done
  [ "$state" = "$count" ] || fail "$prefix: $state of $count runs succeeded"
  [ "$(grep -c ":${prefix}_" "$SIDE_EFFECT")" = "$count" ] || fail "$prefix: not $count executions"
  [ "$(grep ":${prefix}_" "$SIDE_EFFECT" | sort -u | wc -l | tr -d ' ')" = "$count" ] ||
    fail "$prefix: a run executed twice"
}

# Nothing left anywhere on the broker (the Celery worker acks just after the task).
broker_empty() {
  local left=""
  for _ in $(seq 1 30); do
    left="$(redis_cli HLEN unacked) $(redis_cli LLEN default) $(redis_cli LLEN "$HOLD") $(redis_cli LLEN mixed_b) $(redis_cli LLEN "$HOLD_B")"
    [ "$left" = "0 0 0 0 0" ] && return 0
    sleep 1
  done
  fail "left on the broker (unacked default hold mixed_b hold_b): $left"
}

# `worker|queue|count` of the prefix's tasks: the Celery worker's tasks carry its container's name.
share() {
  psql_q "select case when hostname = '$CELERY_HOST' then 'celery' else 'rust' end, queue, count(*)
            from task_instance where run_id like '$1\_%' group by 1, 2 order by 1, 2"
}

cp harness/worker/fixtures/mixed_queue.py dags/mixed_queue.py
mkdir -p logs
rm -f "$SIDE_EFFECT" /tmp/mixed-queue-worker.log
sh scripts/db-reset.sh >/dev/null
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from dag where dag_id in ('mixed_queue', 'mixed_queue_b')")" = "2" ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from dag where dag_id in ('mixed_queue', 'mixed_queue_b')")" = "2" ] ||
  fail "the dag-processor did not pick up the mixed queue fixtures"
psql_q "update dag set is_paused = false where dag_id in ('mixed_queue', 'mixed_queue_b')" >/dev/null

$COMPOSE stop airflow-scheduler airflow-worker >/dev/null
kill_own "target/debug/airflow-scheduler"
kill_own "target/debug/airflow-execution"
kill_own "target/debug/airflow-worker"
redis_cli DEL default mixed_b "$HOLD" "$HOLD_B" unacked unacked_index unacked_mutex >/dev/null
(sh scripts/run-rust-execution.sh > /tmp/mixed-queue-execution.log 2>&1 &)
code=""
for _ in $(seq 1 30); do
  code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18093/execution/health || true)
  [ "$code" = "200" ] && break
  sleep 1
done
[ "$code" = "200" ] || fail "the native Execution API did not start"
(sh scripts/run-rust-scheduler.sh > /tmp/mixed-queue-scheduler.log 2>&1 &)
$COMPOSE start airflow-worker >/dev/null
wait_celery
CELERY_HOST="$($COMPOSE exec -T airflow-worker printenv HOSTNAME < /dev/null | tr -d '\r')"

# 1. Neither worker is starved. The split between two idle workers is timing: each re-issues its
#    blocking pop about every second and rejoins Redis's line, so no share is asserted.
start_rust default
for i in $(seq 1 40); do
  submit mixed_queue "share_$i"
  sleep 2
done
ran_once share 40
broker_empty
share share
for worker in celery rust; do
  got=$(share share | awk -F'|' -v w="$worker" '$1 == w { n += $3 } END { print n + 0 }')
  [ "$got" -ge 1 ] || fail "$worker got nothing of 40 tasks"
done

# 2. A warm stop in the middle of the traffic.
for i in $(seq 1 20); do
  submit mixed_queue "stop_$i"
  [ "$i" != 5 ] || kill -TERM "$RUST_PID"
  sleep 0.5
done
wait "$RUST_PID" || fail "the native worker did not exit 0 on SIGTERM"
RUST_PID=""
ran_once stop 20
[ "$(redis_cli LLEN "$HOLD")" = "0" ] || fail "the stopped worker left a held message"
broker_empty

# 3. The limit: a message a killed worker left on the hold list waits for a native worker.
$COMPOSE stop airflow-worker >/dev/null
submit mixed_queue stranded_1
for _ in $(seq 1 60); do
  [ "$(redis_cli LLEN default)" = "1" ] && break
  sleep 1
done
[ "$(redis_cli LLEN default)" = "1" ] || fail "the stranded run was not published"
redis_cli RPOPLPUSH default "$HOLD" >/dev/null
$COMPOSE start airflow-worker >/dev/null
wait_celery
sleep 10
[ "$(psql_q "select state from task_instance where run_id = 'stranded_1'")" = "queued" ] ||
  fail "a Python worker ran a held message: update ADR-131"
start_rust default
ran_once stranded 1
broker_empty
stop_rust

# 4. Two queues, one native slot: it must not serve only the queue it served last.
$COMPOSE exec -T airflow-worker sh -c "$CELERY control add_consumer mixed_b" >/dev/null
start_rust default,mixed_b
for i in $(seq 1 20); do
  submit mixed_queue "two_a_$i"
  sleep 2
  submit mixed_queue_b "two_b_$i"
  sleep 2
done
ran_once two 40
broker_empty
share two
for queue in default mixed_b; do
  got=$(share two | awk -F'|' -v q="$queue" '$1 == "rust" && $2 == q { n += $3 } END { print n + 0 }')
  [ "$got" -ge 1 ] || fail "the native worker got nothing from $queue"
done
stop_rust

echo "mixed queue: ok"
