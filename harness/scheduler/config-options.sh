#!/usr/bin/env bash
# Configuration A/B: the same airflow.cfg values change the same workload fields under the
# 3.4.1 scheduler and the native one. The workload published to Redis carries the rendered log
# path, the token lifetime (`[scheduler] task_queued_timeout`) and the task queue
# (`[operators] default_queue`); decode both messages and compare them.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

BASE="http://localhost:8080"
TOKEN="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(mktemp -d)"
RUST_PIDS=()
ONE_OFF="cfg-original-scheduler"
QUEUE="cfg_queue_probe"
LOG_TEMPLATE="{{ ti.dag_id }}/{{ ts }}/{{ try_number }}.log"

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
redis_cli() { $COMPOSE exec -T redis redis-cli -n 0 --raw "$@" < /dev/null | tr -d '\r'; }

cleanup() {
  local rc=$?
  if [ "$rc" -ne 0 ]; then
    echo "--- scheduler log ---" >&2
    tail -40 /tmp/config-options-scheduler.log >&2 || true
    # The one-off is removed below: without its log, a failure on the original side says nothing.
    echo "--- original scheduler log ---" >&2
    docker logs "$ONE_OFF" 2>&1 | tail -80 >&2 || true
    echo "--- task instances and broker keys ---" >&2
    psql_q "select run_id, state, queue, executor, try_number from task_instance where dag_id = 'config_options'" >&2 || true
    redis_cli KEYS '*' >&2 || true
  fi
  [ -f "$WORK/airflow.cfg" ] && cp "$WORK/airflow.cfg" config/airflow.cfg
  for pid in ${RUST_PIDS[@]+"${RUST_PIDS[@]}"}; do kill "$pid" 2>/dev/null || true; done
  kill_own "target/debug/airflow-scheduler"
  docker rm -f "$ONE_OFF" >/dev/null 2>&1 || true
  $COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
  rm -f dags/config_options.py
  rm -rf "$WORK"
}
trap cleanup EXIT

cp harness/scheduler/fixtures/config_options.py dags/config_options.py
# Nothing may consume the probe queue. An earlier step's cleanup returns before the worker it
# restarted has read airflow.cfg: it would then listen on the changed default queue.
$COMPOSE stop airflow-worker >/dev/null
# The run's pinned log_template is seeded from airflow.cfg, and the reader uses the pinned
# row: change the file so the seed and both schedulers see one template.
cp config/airflow.cfg "$WORK/airflow.cfg"
sed -i.orig -e "s|^log_filename_template = .*|log_filename_template = $LOG_TEMPLATE|" \
  -e "s|^default_queue = .*|default_queue = $QUEUE|" config/airflow.cfg
rm -f config/airflow.cfg.orig
# The operator reads its queue while the Dag file is parsed, so the dag processor must see the
# new default before the parse below.
$COMPOSE restart airflow-dag-processor >/dev/null
sh scripts/db-reset.sh >/dev/null
# The reference dag-processor re-parses the corpus after the reset: a loaded machine needs more
# than the default three minutes. DAGPROC_REFERENCE_WAIT is in seconds.
for _ in $(seq 1 $(( ${DAGPROC_REFERENCE_WAIT:-180} / 2 ))); do
  [ "$(psql_q "select count(*) from dag where dag_id = 'config_options'")" = "1" ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from dag where dag_id = 'config_options'")" = "1" ] || {
  echo "the dag-processor did not parse config_options" >&2
  exit 1
}
psql_q "update dag set is_paused = true where dag_id <> 'config_options'" >/dev/null
psql_q "update dag set is_paused = false where dag_id = 'config_options'" >/dev/null

submit() {
  local run="$1" logical_date="$2" status body
  body="$(mktemp)"
  status=$(curl -sS -o "$body" -w '%{http_code}' -X POST -H "Authorization: Bearer $TOKEN" \
    -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$run\",\"logical_date\":\"$logical_date\"}" \
    "$BASE/api/v2/dags/config_options/dagRuns")
  if [ "$status" -lt 200 ] || [ "$status" -ge 300 ]; then
    echo "creating $run failed: HTTP $status $(cat "$body")" >&2
    rm -f "$body"
    return 1
  fi
  rm -f "$body"
}

wait_queued() {
  local run="$1" count="" log="${2:-/tmp/config-options-scheduler.log}"
  for _ in $(seq 1 180); do
    count=$(psql_q "select count(*) from task_instance where dag_id = 'config_options' and run_id = '$run' and state = 'queued'")
    [ "$count" = "1" ] && return 0
    sleep 1
  done
  echo "config_options/$run was not queued (count=${count:-missing})" >&2
  tail -30 "$log" >&2 || true
  return 1
}

# The workload frame of one task, as the published message carries it.
capture() {
  local run="$1" log="$2"
  local message="$WORK/$run.json"
  wait_queued "$run" "$log"
  for _ in $(seq 1 60); do
    redis_cli LINDEX "$QUEUE" 0 > "$message"
    # A missing element prints an empty line, and the task is `queued` before it is published.
    grep -q . "$message" && break
    sleep 1
  done
  grep -q . "$message" || { echo "no workload was published to $QUEUE" >&2; return 1; }
  redis_cli DEL "$QUEUE" >/dev/null
  .venv/bin/python - "$message" <<'PY'
import base64, json, sys

frame = json.load(open(sys.argv[1], encoding="utf-8"))
body = json.loads(base64.b64decode(frame["body"]))
workload = json.loads(body[0][0])
token = workload["token"].split(".")
claims = json.loads(base64.urlsafe_b64decode(token[1] + "=" * (-len(token[1]) % 4)))
print(f"log_path={workload['log_path']}")
print(f"token_lifetime={claims['exp'] - claims['iat']}")
print(f"queue={workload['ti']['queue']}")
PY
}

# A run without a logical date renders its `run_after` as `ts`
# (`prepare_task_log_contexts`, `task_log_address.py:258`). The Dag stays paused until the run
# row is fixed, so the scheduler cannot queue it with the API date first.
without_logical_date() {
  local run="$1" log="$2"
  psql_q "update dag set is_paused = true where dag_id = 'config_options'" >/dev/null
  submit "$run" 2026-11-16T00:00:00Z
  psql_q "update dag_run set logical_date = null, run_after = '2026-11-17 00:00:00+00' \
          where dag_id = 'config_options' and run_id = '$run'" >/dev/null
  psql_q "update dag set is_paused = false where dag_id = 'config_options'" >/dev/null
  capture "$run" "$log"
}

# 1. The 3.4.1 scheduler, one-off with the changed options.
$COMPOSE stop airflow-scheduler >/dev/null
docker rm -f "$ONE_OFF" >/dev/null 2>&1 || true
$COMPOSE run --rm -d --no-deps --name "$ONE_OFF" \
  -e AIRFLOW__SCHEDULER__TASK_QUEUED_TIMEOUT=123 \
  airflow-scheduler >/dev/null
submit cfg_run_original 2026-11-18T00:00:00Z
capture cfg_run_original /dev/null > "$WORK/original.txt"
without_logical_date cfg_run_original_null /dev/null >> "$WORK/original.txt"
docker rm -f "$ONE_OFF" >/dev/null

# 2. The native scheduler with the same environment.
AIRFLOW__SCHEDULER__TASK_QUEUED_TIMEOUT=123 \
  sh scripts/run-rust-scheduler.sh > /tmp/config-options-scheduler.log 2>&1 &
RUST_PIDS+=("$!")
sleep 2
# Two runs of one Dag cannot share a logical date, and the template renders it: the original
# run is removed so the native run takes the same date and both sides compare equal.
psql_q "delete from task_instance where dag_id = 'config_options' and run_id = 'cfg_run_original'" >/dev/null
psql_q "delete from dag_run where dag_id = 'config_options' and run_id = 'cfg_run_original'" >/dev/null
submit cfg_run_rust 2026-11-18T00:00:00Z
capture cfg_run_rust /tmp/config-options-scheduler.log > "$WORK/rust.txt"
without_logical_date cfg_run_rust_null /tmp/config-options-scheduler.log >> "$WORK/rust.txt"

echo "original:"; cat "$WORK/original.txt"
echo "rust:"; cat "$WORK/rust.txt"
diff -u "$WORK/original.txt" "$WORK/rust.txt"
grep -qx "log_path=config_options/2026-11-18T00:00:00+00:00/1.log" "$WORK/rust.txt"
grep -qx "log_path=config_options/2026-11-17T00:00:00+00:00/1.log" "$WORK/rust.txt"
grep -qx "token_lifetime=123" "$WORK/rust.txt"
grep -qx "queue=$QUEUE" "$WORK/rust.txt"
echo "CONFIG OPTIONS MATCH"
