#!/usr/bin/env bash
# W2 hardening: zygote generations, fork timeout/late forks, hostname_callable, HTTPS private CA
# and base_url fallback, XCom over 64 MiB and legacy-selection logging.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh

BASE="http://localhost:8080"
REST="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
HOME_DIR="$(mktemp -d)"
WORK="$HOME_DIR/work"
mkdir -p "$WORK" "$HOME_DIR/logs" "$HOME_DIR/home"
SIDE_EFFECT="$WORK/probe-side-effects.txt"
ON_KILL="$WORK/on-kill.txt"
ON_KILL_STARTED="$WORK/on-kill-started.txt"
DAGS="hardening_kill hardening_next hardening_hold hardening_probe hardening_big_xcom hardening_quick hardening_load hardening_on_kill"
WORKER_LOG="$WORK/worker.log"
TLS_PROXY_LOG="$WORK/tls-proxy.log"

psql_q() {
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null
}

cleanup() {
  pkill -f "target/debug/airflow-worker" 2>/dev/null || true
  pkill -f "airflow-execution" 2>/dev/null || true
  pkill -f "harness/worker/fixtures/tls_proxy.py" 2>/dev/null || true
  rm -f dags/hardening_kill.py dags/hardening_fork_timeout.py dags/hardening_big_xcom.py \
    dags/hardening_quick.py dags/hardening_load.py dags/hardening_on_kill.py dags/hostname_fixture.py
  $COMPOSE start airflow-worker >/dev/null 2>&1 || true
  rm -rf "$HOME_DIR"
}
trap cleanup EXIT

stop_worker() {
  pkill -f "target/debug/airflow-worker" 2>/dev/null || true
  for _ in $(seq 1 100); do
    pgrep -f "target/debug/airflow-worker" >/dev/null || break
    sleep 0.05
  done
}

start_worker() {
  local log="$1"
  shift
  stop_worker
  (env \
    AIRFLOW_HOME="$HOME_DIR/home" \
    AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" \
    AIRFLOW__LOGGING__BASE_LOG_FOLDER="$HOME_DIR/logs" \
    AIRFLOW__CORE__HOSTNAME_CALLABLE="hostname_fixture.resolve" \
    PYTHONPATH="$PWD/harness/worker/fixtures${PYTHONPATH:+:$PYTHONPATH}" \
    RUST_WORKER_PYTHON="$PWD/.venv/bin/python" \
    RUST_WORKER_EXECUTION_URL="http://localhost:18093/execution/" \
    RUST_WORKER_CONCURRENCY=4 \
    RUST_WORKER_ZYGOTE_IDLE_SECS=60 \
    RUST_WORKER_ZYGOTE_FORK_TIMEOUT_SECS=2 \
    HARDENING_SIDE_EFFECT_FILE="$SIDE_EFFECT" \
    HARDENING_ON_KILL_FILE="$ON_KILL" \
    HARDENING_ON_KILL_STARTED="$ON_KILL_STARTED" \
    AIRFLOW__WORKERS__EXECUTION_API_TIMEOUT=30 \
    "$@" \
    target/debug/airflow-worker > "$log" 2>&1 &)
  sleep 2
}

trigger_run() {
  local dag="$1" run="$2" logical="${3:-2026-11-19T00:00:00Z}"
  local code
  code=$(curl -sS -o /dev/null -w '%{http_code}' -X POST -H "Authorization: Bearer $REST" \
    -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$run\",\"logical_date\":\"$logical\"}" \
    "$BASE/api/v2/dags/$dag/dagRuns")
  [ "$code" = "200" ] || [ "$code" = "201" ] || {
    echo "cannot trigger $dag/$run: HTTP $code" >&2
    exit 1
  }
}

run_state() {
  psql_q "select coalesce(state, '') from dag_run where dag_id='$1' and run_id='$2'"
}

wait_run_terminal() {
  local dag="$1" run="$2" timeout="${3:-180}" state=""
  for _ in $(seq 1 $((timeout * 2))); do
    state=$(run_state "$dag" "$run")
    case "$state" in success|failed) return 0 ;; esac
    sleep 0.5
  done
  echo "run $dag/$run did not finish: ${state:-missing}" >&2
  tail -40 "$WORKER_LOG" >&2 || true
  return 1
}

wait_task_states() {
  local dag="$1" run="$2" expected="$3" timeout="${4:-120}"
  for _ in $(seq 1 $((timeout * 2))); do
    local count
    count=$(psql_q "select count(*) from task_instance where dag_id='$dag' and run_id='$run' and state in ('success','failed','upstream_failed','skipped','removed')")
    [ "$count" = "$expected" ] && return 0
    sleep 0.5
  done
  echo "tasks for $dag/$run did not reach $expected terminal states" >&2
  return 1
}

wait_running() {
  local dag="$1" run="$2" expected="$3" timeout="${4:-90}"
  for _ in $(seq 1 $((timeout * 2))); do
    local count
    count=$(psql_q "select count(*) from task_instance where dag_id='$dag' and run_id='$run' and state='running'")
    [ "$count" -ge "$expected" ] && return 0
    sleep 0.25
  done
  echo "tasks for $dag/$run did not all start running" >&2
  return 1
}

worker_pid() {
  pgrep -f "target/debug/airflow-worker" | head -1
}

cpu_seconds() {
  python3 - "$1" <<'PY'
import subprocess, sys
out = subprocess.check_output(["ps", "-o", "cputime=", "-p", sys.argv[1]], text=True).strip()
days = 0
if "-" in out:
    d, out = out.split("-", 1)
    days = int(d)
parts = out.split(":")
seconds = float(parts[-1])
minutes = int(parts[-2])
hours = int(parts[-3]) if len(parts) >= 3 else 0
print(days * 86400 + hours * 3600 + minutes * 60 + seconds)
PY
}

assert_cpu_flat() {
  local pid="$1" label="$2" before after delta
  before=$(cpu_seconds "$pid")
  sleep 2
  after=$(cpu_seconds "$pid")
  delta=$(python3 - "$before" "$after" <<'PY'
import sys
print(f"{float(sys.argv[2]) - float(sys.argv[1]):.3f}")
PY
)
  python3 - "$delta" <<'PY'
import sys
delta = float(sys.argv[1])
assert delta < 0.5, f"worker CPU delta {delta}s is not flat"
print(f"worker CPU delta {delta}s")
PY
  echo "cpu flat $label"
}

cp harness/worker/fixtures/hardening_kill.py \
  harness/worker/fixtures/hardening_fork_timeout.py \
  harness/worker/fixtures/hardening_big_xcom.py \
  harness/worker/fixtures/hardening_quick.py \
  harness/worker/fixtures/hardening_load.py \
  harness/worker/fixtures/hardening_on_kill.py \
  harness/worker/fixtures/hostname_fixture.py dags/

sh scripts/db-reset.sh >/dev/null
for _ in $(seq 1 90); do
  count=$(psql_q "select count(*) from dag where dag_id in ('hardening_kill','hardening_next','hardening_hold','hardening_probe','hardening_big_xcom','hardening_quick','hardening_load','hardening_on_kill')")
  [ "$count" = "8" ] && break
  sleep 2
done
[ "$count" = "8" ] || { echo "the dag-processor did not pick up hardening fixtures ($count)" >&2; exit 1; }
psql_q "update dag set is_paused=false where dag_id in ('hardening_kill','hardening_next','hardening_hold','hardening_probe','hardening_big_xcom','hardening_quick','hardening_load','hardening_on_kill')" >/dev/null

pkill -f airflow-execution 2>/dev/null || true
pkill -f "target/debug/airflow-worker" 2>/dev/null || true
$COMPOSE stop airflow-worker >/dev/null
(sh scripts/run-rust-execution.sh > /tmp/hardening-execution.log 2>&1 &)
for _ in $(seq 1 30); do
  code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18093/execution/health || true)
  [ "$code" = "200" ] && break
  sleep 1
done
[ "$code" = "200" ] || { echo "the native Execution API did not start" >&2; exit 1; }

# 1. kill -9 the shared zygote with four tasks running: all finish success, CPU stays flat, the next
# task runs on a new zygote, and hostname comes from get_hostname()/hostname_callable.
start_worker "$WORKER_LOG"
trigger_run hardening_kill kill_1
wait_running hardening_kill kill_1 4
pid=$(worker_pid)
old_zygote=$(pgrep -P "$pid" | head -1)
[ -n "$old_zygote" ] || { echo "no zygote child under worker $pid" >&2; exit 1; }
kill -9 "$old_zygote"
assert_cpu_flat "$pid" after-zygote-kill
wait_run_terminal hardening_kill kill_1 120
[ "$(run_state hardening_kill kill_1)" = "success" ] || {
  echo "tasks did not succeed after zygote SIGKILL" >&2
  exit 1
}
for task_id in hold_0 hold_1 hold_2 hold_3; do
  [ "$(psql_q "select state from task_instance where dag_id='hardening_kill' and run_id='kill_1' and task_id='$task_id'")" = "success" ] || {
    echo "$task_id did not finish success after zygote kill" >&2
    exit 1
  }
done
[ "$(psql_q "select hostname from task_instance where dag_id='hardening_kill' and run_id='kill_1' and task_id='hold_0'")" = "custom-worker-host.example" ] || {
  echo "hostname_callable hostname was not used" >&2
  exit 1
}
trigger_run hardening_next next_1
wait_run_terminal hardening_next next_1 90
[ "$(run_state hardening_next next_1)" = "success" ] || { echo "post-kill task failed" >&2; exit 1; }
new_zygote=$(pgrep -P "$pid" | head -1)
[ -n "$new_zygote" ] && [ "$new_zygote" != "$old_zygote" ] || {
  echo "next task did not start a new zygote (old=$old_zygote new=${new_zygote:-none})" >&2
  exit 1
}
grep -q "retired zygote generation" "$WORKER_LOG" || {
  echo "zygote retirement was not reported in the worker log" >&2
  exit 1
}
echo "PASS zygote SIGKILL / hostname / CPU"

# 2. Fork timeout while the zygote is SIGSTOPped: the stopped generation is retired; a task it
# already forked finishes while it is still stopped (independent end check); SIGCONT later makes the
# late fork fail to connect (removed socket dir) and the probe runs exactly once on the new zygote.
rm -f "$SIDE_EFFECT"
retired_before=$(grep -c "retired zygote generation" "$WORKER_LOG" || true)
trigger_run hardening_hold hold_1
wait_running hardening_hold hold_1 2
pid=$(worker_pid)
stopped_zygote=$(pgrep -P "$pid" | head -1)
[ -n "$stopped_zygote" ] || { echo "no zygote to stop" >&2; exit 1; }
kill -STOP "$stopped_zygote"
trigger_run hardening_probe probe_1
for _ in $(seq 1 60); do
  retired_now=$(grep -c "retired zygote generation" "$WORKER_LOG" || true)
  [ "$retired_now" -gt "$retired_before" ] && break
  sleep 0.25
done
[ "${retired_now:-0}" -gt "$retired_before" ] || {
  echo "fork timeout did not retire the stopped zygote" >&2
  tail -40 "$WORKER_LOG" >&2
  exit 1
}
hold_0_state=""
for _ in $(seq 1 120); do
  hold_0_state=$(psql_q "select coalesce(state, '') from task_instance where dag_id='hardening_hold' and run_id='hold_1' and task_id='hold_0'")
  [ "$hold_0_state" = "success" ] && break
  sleep 0.25
done
[ "$hold_0_state" = "success" ] || {
  echo "already-forked task did not finish while retired zygote was stopped ($hold_0_state)" >&2
  exit 1
}
kill -CONT "$stopped_zygote"
wait_run_terminal hardening_probe probe_1 120
[ "$(run_state hardening_probe probe_1)" = "success" ] || { echo "probe run failed" >&2; exit 1; }
wait_run_terminal hardening_hold hold_1 120
[ "$(run_state hardening_hold hold_1)" = "success" ] || { echo "hold run failed" >&2; exit 1; }
side_count=$(wc -l < "$SIDE_EFFECT" | tr -d ' ')
[ "$side_count" = "1" ] || {
  echo "probe executed $side_count times (late fork duplicated work)" >&2
  cat "$SIDE_EFFECT" >&2 || true
  exit 1
}
echo "PASS fork timeout / retired independent end / late fork once"

# 3. XCom > 64 MiB (both SetXCom request and GetXCom response frames).
trigger_run hardening_big_xcom big_1
wait_run_terminal hardening_big_xcom big_1 240
[ "$(run_state hardening_big_xcom big_1)" = "success" ] || {
  echo "large XCom run failed" >&2
  tail -60 "$WORKER_LOG" >&2
  exit 1
}
grep -q "BIG_XCOM_OK 69206016" "$HOME_DIR/logs/dag_id=hardening_big_xcom/run_id=big_1/task_id=check/attempt=1.log" || {
  echo "large XCom check marker missing from task log" >&2
  exit 1
}
echo "PASS XCom > 64 MiB"

# 4. HTTPS with a private CA, client certificate, and execution URL derived from [api] base_url;
# then a self-signed server certificate trusted through [api] ssl_cert.
TLS_DIR="$WORK/tls"
mkdir -p "$TLS_DIR"
openssl req -x509 -newkey rsa:2048 -nodes -keyout "$TLS_DIR/ca.key" -out "$TLS_DIR/ca.crt" \
  -days 2 -subj "/CN=hardening-ca" >/dev/null 2>&1
cat > "$TLS_DIR/server.ext" <<'EOF'
subjectAltName=DNS:localhost,IP:127.0.0.1
extendedKeyUsage=serverAuth
EOF
openssl req -newkey rsa:2048 -nodes -keyout "$TLS_DIR/server.key" -out "$TLS_DIR/server.csr" \
  -subj "/CN=localhost" >/dev/null 2>&1
openssl x509 -req -in "$TLS_DIR/server.csr" -CA "$TLS_DIR/ca.crt" -CAkey "$TLS_DIR/ca.key" \
  -set_serial 1 -out "$TLS_DIR/server.crt" -days 2 -extfile "$TLS_DIR/server.ext" >/dev/null 2>&1
cat > "$TLS_DIR/client.ext" <<'EOF'
extendedKeyUsage=clientAuth
EOF
openssl req -newkey rsa:2048 -nodes -keyout "$TLS_DIR/client.key" -out "$TLS_DIR/client.csr" \
  -subj "/CN=hardening-client" >/dev/null 2>&1
openssl x509 -req -in "$TLS_DIR/client.csr" -CA "$TLS_DIR/ca.crt" -CAkey "$TLS_DIR/ca.key" \
  -set_serial 2 -out "$TLS_DIR/client.crt" -days 2 -extfile "$TLS_DIR/client.ext" >/dev/null 2>&1
openssl req -new -newkey rsa:2048 -nodes -keyout "$TLS_DIR/self.key" -out "$TLS_DIR/self.csr" \
  -subj "/CN=localhost" >/dev/null 2>&1
openssl x509 -req -in "$TLS_DIR/self.csr" -signkey "$TLS_DIR/self.key" -set_serial 3 \
  -out "$TLS_DIR/self.crt" -days 2 -extfile "$TLS_DIR/server.ext" >/dev/null 2>&1

python3 harness/worker/fixtures/tls_proxy.py --listen 18443 --backend 127.0.0.1:18093 \
  --cert "$TLS_DIR/server.crt" --key "$TLS_DIR/server.key" --ca "$TLS_DIR/ca.crt" \
  --require-client --log "$TLS_PROXY_LOG" > "$WORK/tls-proxy-mtls.log" 2>&1 &
proxy_pid=$!
python3 harness/worker/fixtures/tls_proxy.py --listen 18444 --backend 127.0.0.1:18093 \
  --cert "$TLS_DIR/self.crt" --key "$TLS_DIR/self.key" --log "$TLS_PROXY_LOG" \
  > "$WORK/tls-proxy-self.log" 2>&1 &
self_proxy_pid=$!
sleep 1
stop_worker
(env -u RUST_WORKER_EXECUTION_URL -u AIRFLOW__CORE__EXECUTION_API_SERVER_URL \
  AIRFLOW_HOME="$HOME_DIR/home" \
  AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" \
  AIRFLOW__LOGGING__BASE_LOG_FOLDER="$HOME_DIR/logs" \
  AIRFLOW__CORE__HOSTNAME_CALLABLE="hostname_fixture.resolve" \
  AIRFLOW__API__BASE_URL="https://localhost:18443" \
  AIRFLOW__API__SSL_CA_FILE="$TLS_DIR/ca.crt" \
  AIRFLOW__API__CLIENT_SSL_CERT="$TLS_DIR/client.crt" \
  AIRFLOW__API__CLIENT_SSL_KEY="$TLS_DIR/client.key" \
  AIRFLOW__WORKERS__EXECUTION_API_TIMEOUT=10 \
  PYTHONPATH="$PWD/harness/worker/fixtures" \
  RUST_WORKER_PYTHON="$PWD/.venv/bin/python" \
  RUST_WORKER_CONCURRENCY=2 \
  target/debug/airflow-worker > "$WORK/worker-mtls.log" 2>&1 &)
sleep 2
trigger_run hardening_quick tls_mtls
wait_run_terminal hardening_quick tls_mtls 90
[ "$(run_state hardening_quick tls_mtls)" = "success" ] || {
  echo "HTTPS mTLS/base_url fallback run failed" >&2
  tail -40 "$WORK/worker-mtls.log" >&2
  exit 1
}
grep -q "PATCH /execution/task-instances/" "$TLS_PROXY_LOG" || {
  echo "base_url fallback did not reach the HTTPS proxy" >&2
  cat "$TLS_PROXY_LOG" >&2 || true
  exit 1
}
kill "$proxy_pid" 2>/dev/null || true
stop_worker
(env -u RUST_WORKER_EXECUTION_URL -u AIRFLOW__CORE__EXECUTION_API_SERVER_URL \
  AIRFLOW_HOME="$HOME_DIR/home" \
  AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" \
  AIRFLOW__LOGGING__BASE_LOG_FOLDER="$HOME_DIR/logs" \
  AIRFLOW__CORE__HOSTNAME_CALLABLE="hostname_fixture.resolve" \
  AIRFLOW__API__BASE_URL="https://localhost:18444" \
  AIRFLOW__API__SSL_CERT="$TLS_DIR/self.crt" \
  AIRFLOW__WORKERS__EXECUTION_API_TIMEOUT=10 \
  PYTHONPATH="$PWD/harness/worker/fixtures" \
  RUST_WORKER_PYTHON="$PWD/.venv/bin/python" \
  RUST_WORKER_CONCURRENCY=2 \
  target/debug/airflow-worker > "$WORK/worker-sslcert.log" 2>&1 &)
sleep 2
trigger_run hardening_quick tls_cert 2026-11-19T00:00:01Z
wait_run_terminal hardening_quick tls_cert 90
[ "$(run_state hardening_quick tls_cert)" = "success" ] || {
  echo "HTTPS ssl_cert run failed" >&2
  tail -40 "$WORK/worker-sslcert.log" >&2
  exit 1
}
kill "$self_proxy_pid" 2>/dev/null || true
echo "PASS HTTPS private CA / base_url / ssl_cert"

# 5. Legacy bridge selection is decided once and logged for every documented fallback setting.
check_fallback() {
  local expected="$1" log="$2"; shift 2
  stop_worker
  (env \
    AIRFLOW_HOME="$HOME_DIR/home" \
    AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags" \
    AIRFLOW__LOGGING__BASE_LOG_FOLDER="$HOME_DIR/logs" \
    AIRFLOW__CORE__HOSTNAME_CALLABLE="hostname_fixture.resolve" \
    PYTHONPATH="$PWD/harness/worker/fixtures" \
    RUST_WORKER_PYTHON="$PWD/.venv/bin/python" \
    RUST_WORKER_EXECUTION_URL="http://localhost:18093/execution/" \
    "$@" \
    target/debug/airflow-worker > "$log" 2>&1 &
  )
  for _ in $(seq 1 40); do
    grep -Fq "legacy Python bridge selected" "$log" && break
    sleep 0.1
  done
  grep -Fq "legacy Python bridge selected ($expected)" "$log" || {
    echo "fallback $expected was not logged" >&2
    cat "$log" >&2
    exit 1
  }
}
check_fallback "[logging] secret_mask_adapter" "$WORK/fb-mask.log" AIRFLOW__LOGGING__SECRET_MASK_ADAPTER="urllib.parse.quote"
check_fallback "[sdk] coordinators" "$WORK/fb-coordinators.log" AIRFLOW__SDK__COORDINATORS='{"x":{"classpath":"y"}}'
check_fallback "[sdk] queue_to_coordinator" "$WORK/fb-queue.log" AIRFLOW__SDK__QUEUE_TO_COORDINATOR='{"q":"x"}'
check_fallback "[core] execute_tasks_new_python_interpreter" "$WORK/fb-exec.log" AIRFLOW__CORE__EXECUTE_TASKS_NEW_PYTHON_INTERPRETER=true
check_fallback "[traces] otel_on" "$WORK/fb-otel.log" AIRFLOW__TRACES__OTEL_ON=true
check_fallback "[logging] remote_logging (provider Python upload)" "$WORK/fb-remote.log" AIRFLOW__LOGGING__REMOTE_LOGGING=true
check_fallback "[logging] logging_config_class" "$WORK/fb-logcfg.log" AIRFLOW__LOGGING__LOGGING_CONFIG_CLASS="custom.logging.Config"
stop_worker
echo "PASS legacy fallbacks"

# 6. Fork-cap planned recycling under constant load: four slots and max_forks=4 retire the first
# generation while its tasks are still running; the next task starts a second generation.
start_worker "$WORK/worker-load.log" RUST_WORKER_BRIDGE_MAX_TASKS=1
trigger_run hardening_load load_1
wait_running hardening_load load_1 4
pid=$(worker_pid)
old_zygote=$(pgrep -P "$pid" | head -1)
[ -n "$old_zygote" ] || { echo "no zygote child under worker $pid" >&2; exit 1; }
new_zygote=""
for _ in $(seq 1 120); do
  while read -r candidate; do
    if [ -n "$candidate" ] && [ "$candidate" != "$old_zygote" ]; then
      new_zygote="$candidate"
      break
    fi
  done < <(pgrep -P "$pid" || true)
  if [ -n "$new_zygote" ]; then
    break
  fi
  sleep 0.25
done
[ -n "$new_zygote" ] || {
  echo "fork cap did not recycle a busy zygote generation" >&2
  tail -40 "$WORK/worker-load.log" >&2
  exit 1
}
grep -q "retired zygote generation .* (fork limit reached)" "$WORK/worker-load.log" || {
  echo "planned fork-cap retirement was not logged" >&2
  exit 1
}
wait_run_terminal hardening_load load_1 120
[ "$(run_state hardening_load load_1)" = "success" ] || {
  echo "constant-load run failed" >&2
  tail -60 "$WORK/worker-load.log" >&2
  exit 1
}
echo "PASS fork-cap recycle under load"

# 7. Worker cold shutdown (SIGQUIT after the warm SIGTERM) gives a task's on_kill the configured
# killed_task_cleanup_time to finish before the supervisor SIGKILLs it.
rm -f "$ON_KILL" "$ON_KILL_STARTED"
start_worker "$WORK/worker-onkill.log" AIRFLOW__CORE__KILLED_TASK_CLEANUP_TIME=5
trigger_run hardening_on_kill onkill_1
for _ in $(seq 1 120); do
  [ -s "$ON_KILL_STARTED" ] && break
  sleep 0.25
done
[ -s "$ON_KILL_STARTED" ] || {
  echo "on_kill task did not start" >&2
  tail -60 "$WORK/worker-onkill.log" >&2
  exit 1
}
pid=$(worker_pid)
started=$(date +%s)
kill -TERM "$pid"
sleep 1
kill -0 "$pid" 2>/dev/null || { echo "warm SIGTERM exited the worker with a task running" >&2; exit 1; }
kill -QUIT "$pid"
for _ in $(seq 1 150); do
  kill -0 "$pid" 2>/dev/null || break
  sleep 0.1
done
if kill -0 "$pid" 2>/dev/null; then
  echo "worker did not exit after SIGTERM" >&2
  tail -40 "$WORK/worker-onkill.log" >&2
  exit 1
fi
elapsed=$(( $(date +%s) - started ))
[ -s "$ON_KILL" ] && grep -q "on_kill_complete" "$ON_KILL" || {
  echo "task on_kill did not complete during worker shutdown" >&2
  tail -60 "$WORK/worker-onkill.log" >&2
  exit 1
}
[ "$elapsed" -ge 3 ] || {
  echo "worker killed the task before on_kill completed (${elapsed}s)" >&2
  exit 1
}
stop_worker
echo "PASS SIGTERM on_kill cleanup"

echo "HARDENING MATCHES"
