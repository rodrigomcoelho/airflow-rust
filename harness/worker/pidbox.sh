#!/usr/bin/env bash
# W4: the compose worker healthcheck (`celery inspect ping -d celery@$HOSTNAME`) passes against the
# native worker, and a ping addressed to another node is not answered.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

COMPOSE="docker compose -p airflow-original -f docker-compose.yaml -f compose.harness.yaml"
NODE="celery@rust-probe"

$COMPOSE up -d airflow-worker >/dev/null 2>&1
pkill -f "target/debug/airflow-worker" 2>/dev/null || true
# Started the way the compose does: `command: celery worker` -> `airflow celery worker`.
(AIRFLOW_WORKER_BIN="$PWD/rust/worker/target/debug/airflow-worker" RUST_WORKER_NODENAME="$NODE" \
  rust/app/target/debug/airflow celery worker > /tmp/worker-pidbox.log 2>&1 &)
cleanup() {
  pkill -f "target/debug/airflow-worker" 2>/dev/null || true
}
trap cleanup EXIT
sleep 2

pgrep -f "target/debug/airflow-worker" >/dev/null || {
  echo "airflow celery worker did not start the native worker" >&2
  cat /tmp/worker-pidbox.log >&2
  exit 1
}

ping() {
  $COMPOSE exec -T airflow-worker sh -lc \
    "celery --app airflow.providers.celery.executors.celery_executor.app inspect ping -d '$1'" \
    < /dev/null 2>&1
}

online="$(ping "$NODE")"
echo "$online" | grep -q "celery@rust-probe" || {
  echo "native worker did not answer a directed ping" >&2
  echo "$online" >&2
  exit 1
}
echo "$online" | grep -q "1 node online" || { echo "$online" >&2; exit 1; }

if ping "celery@some-other-node" | grep -q "node online"; then
  echo "native worker answered a ping addressed to another node" >&2
  exit 1
fi

echo "PIDBOX MATCHES"
