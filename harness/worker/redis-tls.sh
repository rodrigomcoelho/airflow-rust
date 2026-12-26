#!/usr/bin/env bash
# WK-10 TLS: the worker and the scheduler reach a Redis that only speaks TLS, with the CA, the
# client certificate and the host name checked, and `global_keyprefix` moves every key. The TLS
# Redis is this step's own container, not a service of the shared stack; certificates are made
# with openssl in the reference image. Each good start runs one task from publish to success.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

BASE="http://localhost:8080"
TOKEN="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
REDIS_IMAGE="$(grep -A 4 '^  redis:' compose.reference.yaml | grep 'image:' | awk '{print $2}' | head -1)"
REDIS_IMAGE="${REDIS_IMAGE:-redis:7.2-bookworm}"
NETWORK="$(docker network ls --filter name=airflow-original_default --format '{{.Name}}' | head -1)"
NAME="airflow-redis-tls-$$"
PORT="$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')"
CERTS="$(mktemp -d "$PWD/.redis-tls.XXXXXX")"
HOME_DIR="$(mktemp -d)"
PREFIX="harness_"
REF_WORKER="redis-tls-worker-$$"
REF_SCHEDULER="redis-tls-scheduler-$$"
SCHEDULER_PID=""
WORKER_PID=""

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
redis_cli() {
  docker exec "$NAME" redis-cli --tls --cacert /tls/ca.crt --cert /tls/client.crt --key /tls/client.key \
    -h localhost -p 6380 "$@" < /dev/null
}

cleanup() {
  local rc=$?
  [ -n "$WORKER_PID" ] && kill "$WORKER_PID" 2>/dev/null || true
  [ -n "$SCHEDULER_PID" ] && kill "$SCHEDULER_PID" 2>/dev/null || true
  kill_own "target/debug/airflow-worker"
  kill_own "target/debug/airflow-scheduler"
  kill_own airflow-execution
  if [ "$rc" -ne 0 ]; then
    echo "--- reference worker log ---" >&2
    docker logs "$REF_WORKER" 2>&1 | tail -60 >&2 || true
    echo "--- reference scheduler log ---" >&2
    docker logs "$REF_SCHEDULER" 2>&1 | tail -60 >&2 || true
    echo "--- scheduler log ---" >&2
    tail -30 /tmp/redis-tls-scheduler.log >&2 2>/dev/null || true
    echo "--- worker log ---" >&2
    tail -30 /tmp/redis-tls-worker.log >&2 2>/dev/null || true
  fi
  docker rm -f "$NAME" "$REF_WORKER" "$REF_SCHEDULER" >/dev/null 2>&1 || true
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
  rm -rf "$CERTS" "$HOME_DIR" dags/redis_tls.py
}
trap cleanup EXIT

[ -n "$NETWORK" ] || { echo "the compose network is not up" >&2; exit 1; }

# ---- certificates ---------------------------------------------------------------------------
# Python 3.13 verifies with VERIFY_X509_STRICT: a CA without keyUsage is refused by 3.4.1.
# The server name is localhost for the host processes and $NAME for the containers on the compose
# network; 127.0.0.1 is deliberately absent, it is the refused host name.
docker run --rm --user root -v "$CERTS:/tls" apache/airflow:3.4.1 bash -c "
set -e
cd /tls
openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.crt -days 1 -subj '/CN=harness-ca' \
  -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign' 2>/dev/null
openssl req -newkey rsa:2048 -nodes -keyout server.key -out server.csr -subj '/CN=localhost' 2>/dev/null
printf 'subjectAltName=DNS:localhost,DNS:$NAME\nbasicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n' > server.ext
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out server.crt -days 1 -extfile server.ext 2>/dev/null
openssl req -newkey rsa:2048 -nodes -keyout client.key -out client.csr -subj '/CN=harness-client' 2>/dev/null
printf 'basicConstraints=CA:FALSE\nkeyUsage=digitalSignature\nextendedKeyUsage=clientAuth\n' > client.ext
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial -out client.crt -days 1 -extfile client.ext 2>/dev/null
openssl req -x509 -newkey rsa:2048 -nodes -keyout other-ca.key -out other-ca.crt -days 1 -subj '/CN=other-ca' \
  -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign' 2>/dev/null
chmod -R a+rwX /tls
" </dev/null

start_redis() {
  # $1: yes (mutual TLS) or no (server certificate only)
  docker rm -f "$NAME" >/dev/null 2>&1 || true
  docker run -d --name "$NAME" --network "$NETWORK" -p "127.0.0.1:$PORT:6380" \
    -v "$CERTS:/tls:ro" "$REDIS_IMAGE" redis-server --port 0 --tls-port 6380 \
    --tls-cert-file /tls/server.crt --tls-key-file /tls/server.key \
    --tls-ca-cert-file /tls/ca.crt --tls-auth-clients "$1" >/dev/null
  for _ in $(seq 1 30); do
    [ "$(redis_cli PING)" = "PONG" ] && return 0
    sleep 1
  done
  echo "the TLS Redis did not answer" >&2
  docker logs "$NAME" 2>&1 | tail -10 >&2
  exit 1
}
start_redis yes

# ---- the Dag and the shared stack ------------------------------------------------------------
cp harness/worker/fixtures/redis_tls.py dags/
sh scripts/db-reset.sh >/dev/null
for _ in $(seq 1 120); do
  [ "$(psql_q "select count(*) from dag where dag_id = 'redis_tls'")" = "1" ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from dag where dag_id = 'redis_tls'")" = "1" ] || {
  echo "the dag-processor did not parse redis_tls" >&2; exit 1; }
psql_q "update dag set is_paused = false where dag_id = 'redis_tls'" >/dev/null

$COMPOSE stop airflow-scheduler airflow-worker >/dev/null
(sh scripts/run-rust-execution.sh > /tmp/redis-tls-execution.log 2>&1 &)
for _ in $(seq 1 30); do
  curl -s -o /dev/null -m 1 http://localhost:18093/execution/health && break
  sleep 1
done
curl -s -o /dev/null -m 1 http://localhost:18093/execution/health || {
  echo "the execution API did not become healthy" >&2; exit 1; }

# ---- native processes on the TLS broker ------------------------------------------------------
# The TLS options every native process gets; the container side uses the same ones.
tls_env() {
  echo "AIRFLOW__CELERY__SSL_ACTIVE=true AIRFLOW__CELERY__SSL_CACERT=$CERTS/ca.crt AIRFLOW__CELERY__SSL_CERT=$CERTS/client.crt AIRFLOW__CELERY__SSL_KEY=$CERTS/client.key AIRFLOW__CELERY_BROKER_TRANSPORT_OPTIONS__GLOBAL_KEYPREFIX=$PREFIX"
}

start_native() {
  # $1: scheduler or worker; $2: extra env (may be empty); $3: log file
  if [ "$1" = scheduler ]; then
    env RUST_SCHEDULER_REDIS_URL="rediss://localhost:$PORT/0" $(tls_env) $2 \
      sh scripts/run-rust-scheduler.sh > "$3" 2>&1 &
  else
    env AIRFLOW_HOME="$HOME_DIR" AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" \
      AIRFLOW__LOGGING__BASE_LOG_FOLDER="$HOME_DIR/logs" \
      AIRFLOW__CORE__EXECUTION_API_SERVER_URL="http://localhost:18093/execution/" \
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg://airflow:airflow@localhost:15432/airflow" \
      RUST_WORKER_PYTHON="$PWD/.venv/bin/python" \
      RUST_WORKER_EXECUTION_URL="http://localhost:18093/execution/" \
      RUST_WORKER_REDIS_URL="rediss://localhost:$PORT/0" RUST_WORKER_CONCURRENCY=2 \
      $(tls_env) $2 target/debug/airflow-worker > "$3" 2>&1 &
  fi
  NATIVE_PID=$!
}

submit() {
  local run="$1" status
  psql_q "delete from dag_run where dag_id = 'redis_tls'" >/dev/null
  status=$(curl -sS -o /tmp/redis-tls-submit.json -w '%{http_code}' -X POST \
    -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$run\",\"logical_date\":\"2026-11-19T00:00:00Z\"}" \
    "$BASE/api/v2/dags/redis_tls/dagRuns")
  [ "$status" -ge 200 ] && [ "$status" -lt 300 ] || {
    echo "creating $run failed: HTTP $status $(cat /tmp/redis-tls-submit.json)" >&2; exit 1; }
}

wait_published() {
  for _ in $(seq 1 60); do
    [ "$(redis_cli LLEN "${PREFIX}default")" -ge 1 ] && return 0
    sleep 1
  done
  echo "nothing was published to ${PREFIX}default" >&2
  exit 1
}

wait_success() {
  local run="$1" state=""
  for _ in $(seq 1 240); do
    state=$(psql_q "select coalesce(state, '') from dag_run where dag_id = 'redis_tls' and run_id = '$run'")
    [ "$state" = success ] && return 0
    [ "$state" = failed ] && break
    sleep 1
  done
  echo "$run did not succeed (state=${state:-missing})" >&2
  exit 1
}

check_keys() {
  [ "$(redis_cli EXISTS default)" = 0 ] || { echo "a key without the prefix exists" >&2; exit 1; }
  [ "$(redis_cli EXISTS unacked)" = 0 ] || { echo "unacked exists without the prefix" >&2; exit 1; }
  [ "$(redis_cli EXISTS unacked_index)" = 0 ] || { echo "unacked_index exists without the prefix" >&2; exit 1; }
  [ "$(redis_cli EXISTS _kombu.binding.celery)" = 0 ] || { echo "binding key exists without the prefix" >&2; exit 1; }
  [ "$(redis_cli EXISTS "${PREFIX}unacked")" = 0 ] || { echo "the unacked hash was not acked" >&2; exit 1; }
  if redis_cli --scan | grep -q "${PREFIX}${PREFIX}"; then
    echo "a key was prefixed twice" >&2; redis_cli --scan >&2; exit 1
  fi
  local bad
  bad=$(redis_cli --scan | grep -v "^${PREFIX}" || true)
  [ -z "$bad" ] || { echo "broker keys without the prefix: $bad" >&2; exit 1; }
}

# The same options for the 3.4.1 containers.
REF_TLS=(-v "$CERTS:/tls:ro"
  -e "AIRFLOW__CELERY__BROKER_URL=rediss://$NAME:6380/0"
  -e AIRFLOW__CELERY__SSL_ACTIVE=true -e AIRFLOW__CELERY__SSL_CACERT=/tls/ca.crt
  -e AIRFLOW__CELERY__SSL_CERT=/tls/client.crt -e AIRFLOW__CELERY__SSL_KEY=/tls/client.key
  -e "AIRFLOW__CELERY_BROKER_TRANSPORT_OPTIONS__GLOBAL_KEYPREFIX=$PREFIX")

# ---- mutual TLS: both native processes ---------------------------------------
start_native scheduler "" /tmp/redis-tls-scheduler.log; SCHEDULER_PID=$NATIVE_PID
sleep 2
submit mutual_tls
wait_published
start_native worker "RUST_WORKER_NODENAME=celery@redis-tls-rust" /tmp/redis-tls-worker.log; WORKER_PID=$NATIVE_PID
wait_success mutual_tls
# pidbox under the prefix: a 3.4.1 `inspect ping` reaches our worker.
pong="$($COMPOSE run --rm --no-deps -T "${REF_TLS[@]}" --entrypoint bash airflow-worker -c \
  "celery --app airflow.providers.celery.executors.celery_executor.app inspect ping -t 10 -d celery@redis-tls-rust" \
  < /dev/null 2>&1)" || true
grep -q "1 node online" <<<"$pong" || { echo "no pong under the key prefix: $pong" >&2; exit 1; }
check_keys
echo "mutual TLS: prefixed publish, run and ack match"

# ---- one-way TLS: the server does not ask for a client certificate ------------
kill "$WORKER_PID" 2>/dev/null || true; WORKER_PID=""
start_redis no
start_native worker "AIRFLOW__CELERY__SSL_MUTUAL_TLS=false" /tmp/redis-tls-worker.log; WORKER_PID=$NATIVE_PID
sleep 2
submit one_way_tls
wait_success one_way_tls
echo "one-way TLS: run matches"

# ---- a 3.4.1 worker reads our prefixed task -----------------------------------
kill "$WORKER_PID" 2>/dev/null || true; WORKER_PID=""
start_redis yes
submit reference_reads
wait_published
$COMPOSE run -d --no-deps --name "$REF_WORKER" "${REF_TLS[@]}" \
  airflow-worker celery worker -q default -c 1 -H "celery@redis-tls-ref" >/dev/null
wait_success reference_reads
docker rm -f "$REF_WORKER" >/dev/null
echo "the 3.4.1 worker ran our prefixed task"

# ---- our worker reads a task the 3.4.1 scheduler publishes -------------------
kill "$SCHEDULER_PID" 2>/dev/null || true; SCHEDULER_PID=""
$COMPOSE run -d --no-deps --name "$REF_SCHEDULER" "${REF_TLS[@]}" \
  airflow-scheduler >/dev/null
submit we_read
wait_published
start_native worker "" /tmp/redis-tls-worker.log; WORKER_PID=$NATIVE_PID
wait_success we_read
docker rm -f "$REF_SCHEDULER" >/dev/null
echo "our worker ran the 3.4.1 scheduler's prefixed task"

# ---- refusals ---------------------------------------------------------------
expect_refused() {
  local label="$1"; shift
  local out="/tmp/redis-tls-refused-$label.log"
  env AIRFLOW__CELERY__SSL_ACTIVE=true AIRFLOW__CELERY__SSL_CACERT="$CERTS/ca.crt" \
    AIRFLOW__CELERY__SSL_CERT="$CERTS/client.crt" AIRFLOW__CELERY__SSL_KEY="$CERTS/client.key" \
    RUST_WORKER_REDIS_URL="rediss://localhost:$PORT/0" RUST_WORKER_CONCURRENCY=1 \
    "$@" timeout 5 target/debug/airflow-worker > "$out" 2>&1 || true
  if ! grep -q "cannot reach the broker" "$out"; then
    echo "$label was not refused" >&2
    tail -5 "$out" >&2
    exit 1
  fi
  echo "$label refused"
}
kill "$WORKER_PID" 2>/dev/null || true; WORKER_PID=""
expect_refused wrong-ca AIRFLOW__CELERY__SSL_CACERT="$CERTS/other-ca.crt"
expect_refused no-client-cert AIRFLOW__CELERY__SSL_MUTUAL_TLS=false
expect_refused wrong-host RUST_WORKER_REDIS_URL="rediss://127.0.0.1:$PORT/0"

echo "REDIS TLS MATCHES"
