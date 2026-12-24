#!/usr/bin/env bash
# W4/C3: external `celery inspect ping -d celery@$HOSTNAME` and the native Rust worker healthcheck
# both pass against the native worker, a ping to another node is not answered, and the native
# healthcheck leaves no reply queue or binding behind when no worker replies.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
NODE="celery@rust-probe"

$COMPOSE up -d airflow-worker >/dev/null 2>&1
pkill -f "target/debug/airflow-worker" 2>/dev/null || true
# Started the way the compose does: `command: celery worker` -> `airflow celery worker`.
(AIRFLOW_WORKER_BIN="$PWD/target/debug/airflow-worker" RUST_WORKER_NODENAME="$NODE" \
  target/debug/airflow celery worker > /tmp/worker-pidbox.log 2>&1 &)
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

native="$(RUST_WORKER_NODENAME="$NODE" target/debug/airflow-worker --healthcheck)"
echo "$native" | grep -q "celery@rust-probe: OK" || {
  echo "native worker healthcheck did not pass" >&2
  echo "$native" >&2
  exit 1
}

if RUST_WORKER_NODENAME="celery@some-other-node" target/debug/airflow-worker --healthcheck \
  > /tmp/worker-pidbox-other.log 2>&1; then
  echo "native healthcheck passed for a node that did not answer" >&2
  cat /tmp/worker-pidbox-other.log >&2
  exit 1
fi

# An isolated Redis DB has no worker; the timeout path must still remove its reply queue/binding.
if RUST_WORKER_REDIS_URL="redis://localhost:16379/15" RUST_WORKER_NODENAME="$NODE" \
  target/debug/airflow-worker --healthcheck > /tmp/worker-pidbox-empty.log 2>&1; then
  echo "native healthcheck passed without a worker" >&2
  cat /tmp/worker-pidbox-empty.log >&2
  exit 1
fi
leftover="$($COMPOSE exec -T redis redis-cli -n 15 --scan --pattern '*.reply.celery.pidbox' < /dev/null | tr -d '\r')"
if [ -n "$leftover" ]; then
  echo "native healthcheck leaked a reply queue:" >&2
  echo "$leftover" >&2
  exit 1
fi
bindings="$($COMPOSE exec -T redis redis-cli -n 15 SMEMBERS _kombu.binding.reply.celery.pidbox < /dev/null | tr -d '\r')"
if [ -n "$bindings" ]; then
  echo "native healthcheck leaked a reply binding:" >&2
  echo "$bindings" >&2
  exit 1
fi

echo "PIDBOX MATCHES"
