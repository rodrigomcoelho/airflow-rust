#!/usr/bin/env bash
# W2 Linux-only hardening proof, run inside the built worker image:
#  - /proc/<worker>/mem is not readable from a task (PR_SET_DUMPABLE=0)
#  - run_as_user re-exec receives a new structured logging FD via SCM_RIGHTS and its logs land in
#    the UI task log file
# Requires W2_WORKER_IMAGE (default rust-airflow:bench) containing the current Rust worker.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

BASE="http://localhost:8080"
REST="$(cat .dev-token)"
IMAGE="${W2_WORKER_IMAGE:-rust-airflow:bench}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(mktemp -d)"
OVERRIDE="$WORK/override.yaml"
psql_q() {
  $COMPOSE -f "$OVERRIDE" exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null
}

docker image inspect "$IMAGE" >/dev/null 2>&1 || {
  echo "worker image $IMAGE not found; set W2_WORKER_IMAGE to a built checkout image" >&2
  exit 1
}

cp harness/worker/fixtures/hardening_proc_mem.py \
  harness/worker/fixtures/hardening_run_as_user.py \
  harness/worker/fixtures/hostname_fixture.py dags/

cat > "$OVERRIDE" <<EOF
services:
  airflow-worker:
    image: $IMAGE
    user: "0:0"
    entrypoint: []
    # run_as_user needs traversal of the Airflow home to exec its Python, as in a real deployment.
    command: ["sh", "-c", "chmod o+x /home/airflow && exec /usr/local/bin/airflow-worker"]
    environment:
      RUST_WORKER_REDIS_URL: redis://redis:6379/0
      RUST_WORKER_EXECUTION_URL: http://airflow-apiserver:8080/execution/
      RUST_WORKER_PYTHON: python3.13
      RUST_WORKER_CONCURRENCY: "2"
      RUST_WORKER_ZYGOTE_IDLE_SECS: "60"
      AIRFLOW__CORE__HOSTNAME_CALLABLE: hostname_fixture.resolve
      PYTHONPATH: /opt/airflow/dags
    healthcheck:
      disable: true
EOF

cleanup() {
  rm -f dags/hardening_proc_mem.py dags/hardening_run_as_user.py dags/hostname_fixture.py
  $COMPOSE up -d --force-recreate airflow-worker >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

$COMPOSE -f "$OVERRIDE" up -d --force-recreate >/dev/null
sleep 8
for _ in $(seq 1 90); do
  curl -sf -o /dev/null -m 2 http://localhost:8080/api/v2/monitor/health && break
  sleep 1
done
sh scripts/db-reset.sh >/dev/null
for _ in $(seq 1 90); do
  count=$(psql_q "select count(*) from dag where dag_id in ('hardening_proc_mem','hardening_run_as_user')")
  [ "$count" = "2" ] && break
  sleep 2
done
[ "$count" = "2" ] || {
  echo "the dag-processor did not pick up the Linux hardening fixtures ($count)" >&2
  $COMPOSE -f "$OVERRIDE" logs --tail 30 airflow-worker >&2 || true
  exit 1
}
psql_q "update dag set is_paused=false where dag_id in ('hardening_proc_mem','hardening_run_as_user')" >/dev/null

trigger_run() {
  local dag="$1" run="$2" code
  code=$(curl -sS -o /dev/null -w '%{http_code}' -X POST -H "Authorization: Bearer $REST" \
    -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$run\",\"logical_date\":\"2026-11-19T00:00:00Z\"}" \
    "$BASE/api/v2/dags/$dag/dagRuns")
  [ "$code" = "200" ] || [ "$code" = "201" ] || {
    echo "cannot trigger $dag/$run: HTTP $code" >&2
    exit 1
  }
}

wait_run() {
  local dag="$1" run="$2" state="" timeout="${3:-180}"
  for _ in $(seq 1 $((timeout * 2))); do
    state=$(psql_q "select coalesce(state, '') from dag_run where dag_id='$dag' and run_id='$run'")
    case "$state" in success|failed) break ;; esac
    sleep 0.5
  done
  [ "$state" = "success" ] || {
    echo "$dag/$run did not succeed ($state)" >&2
    $COMPOSE -f "$OVERRIDE" logs --tail 80 airflow-worker >&2 || true
    return 1
  }
}

trigger_run hardening_proc_mem mem_1
wait_run hardening_proc_mem mem_1 120
log_file="logs/dag_id=hardening_proc_mem/run_id=mem_1/task_id=check_mem/attempt=1.log"
for _ in $(seq 1 40); do [ -s "$log_file" ] && break; sleep 0.25; done
grep -q "WORKER_MEM_DENIED" "$log_file" || {
  echo "worker memory check did not run" >&2
  tail -40 "$log_file" >&2 || true
  exit 1
}
echo "PASS /proc/<worker>/mem denied"

trigger_run hardening_run_as_user rasu_1
wait_run hardening_run_as_user rasu_1 120
log_file="logs/dag_id=hardening_run_as_user/run_id=rasu_1/task_id=impersonated/attempt=1.log"
for _ in $(seq 1 40); do [ -s "$log_file" ] && break; sleep 0.25; done
grep -q "run_as_user_log_marker uid=65534" "$log_file" || {
  echo "run_as_user structured log marker missing from UI log file" >&2
  tail -80 "$log_file" >&2 || true
  exit 1
}
grep -q "run_as_user_stdout_marker" "$log_file" || {
  echo "run_as_user stdout marker missing from UI log file" >&2
  exit 1
}
if grep -Fq "Unable to re-configure logging after sudo" "$log_file"; then
  echo "run_as_user did not receive a new logging fd via SCM_RIGHTS" >&2
  exit 1
fi
echo "PASS run_as_user logs via SCM_RIGHTS"

echo "HARDENING LINUX MATCHES"
