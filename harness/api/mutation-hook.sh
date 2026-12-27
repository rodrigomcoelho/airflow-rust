#!/usr/bin/env bash
# F10b-mutation-hook: `task_instance_mutation_hook` from `airflow_local_settings` (user code)
# rewrites task instance fields when runs are created by the API, a backfill and the scheduler,
# and a raising hook fails the request without writing a run. A/B against 3.4.1.
#
# The fixture settings file is copied into the stack config folder (whatever checkout the stack
# mounts) and the services are restarted so every Airflow process imports it exactly as a
# deployment would; the child that runs the hook for the Rust side is the same interpreter.
#
#   sh harness/api/mutation-hook.sh            # reference
#   sh harness/api/mutation-hook.sh --rust     # native
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/reference.sh
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
P() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null | tr -d '\r'; }
BASE="http://localhost:8080"
FALLBACK_LOG="/tmp/mutation-hook-fallback.log"
WORK="/tmp/mutation-hook-$([ "$MODE" = "--rust" ] && echo rust || echo original)"
PROBE=mutation_hook_probe
SCHEDULED=mutation_hook_scheduled
BOOM=mutation_hook_boom
IDENTITY=mutation_hook_identity
RETRY=mutation_hook_retry
DAG_FILTER="dag_id like 'mutation_hook_%'"
DAG_COUNT=10
rm -rf "$WORK" && mkdir -p "$WORK"

FRONT=""
SCHED=""
DAGS_DIR=""
CONFIG_DIR=""
API_CTR=""
cleanup() {
  [ -z "$FRONT" ] || kill "$FRONT" 2>/dev/null || true
  [ -z "$SCHED" ] || kill "$SCHED" 2>/dev/null || true
  kill_own target/debug/run-original-stack
  kill_own target/debug/airflow-scheduler
  [ -z "$DAGS_DIR" ] || rm -f "$DAGS_DIR/mutation_hook_probe.py"
  [ -z "$CONFIG_DIR" ] || rm -f "$CONFIG_DIR/airflow_local_settings.py"
  $COMPOSE restart airflow-apiserver airflow-scheduler airflow-dag-processor >/dev/null 2>&1 || true
  $COMPOSE start airflow-worker >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
$COMPOSE up -d >/dev/null 2>&1
# create hook_pool so BashOperator tasks can run
$COMPOSE exec -T postgres psql -U airflow -d airflow -c "insert into slot_pool (pool, slots, description, include_deferred) values ('hook_pool', 128, 'hook pool', false) on conflict do nothing"
API_CTR=$($COMPOSE ps -q airflow-apiserver)
DAGS_DIR=$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/opt/airflow/dags"}}{{.Source}}{{end}}{{end}}' "$API_CTR")
CONFIG_DIR=$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/opt/airflow/config"}}{{.Source}}{{end}}{{end}}' "$API_CTR")
if [ -z "$DAGS_DIR" ] || [ -z "$CONFIG_DIR" ]; then
  echo "cannot find the stack's dags/config mounts" >&2
  exit 1
fi
cp harness/api/fixtures/mutation_hook_probe.py "$DAGS_DIR/"
cp harness/api/fixtures/airflow_local_settings.py "$CONFIG_DIR/"
docker cp scripts/ti_mutation_child.py "$API_CTR:/tmp/ti_mutation_child.py"
$COMPOSE restart airflow-apiserver airflow-scheduler airflow-dag-processor >/dev/null

for _ in $(seq 1 90); do
  code=$(curl -s -o /dev/null -m 2 -w '%{http_code}' "$BASE/api/v2/monitor/health" || true)
  [ "$code" = "200" ] && break
  sleep 2
done
[ "$code" = "200" ] || { echo "the reference API did not become healthy" >&2; exit 1; }
# Creation must be the only writer: no scheduling pass, no worker, from here on.
$COMPOSE stop airflow-scheduler airflow-worker >/dev/null 2>&1 || true
for _ in $(seq 1 120); do
  parsed=$(P "select count(*) from dag where $DAG_FILTER")
  [ "$parsed" = "$DAG_COUNT" ] && break
  sleep 2
done
if [ "$parsed" != "$DAG_COUNT" ]; then
  echo "the mutation hook probe Dags were not parsed" >&2
  P "select filename || '|' || coalesce(stacktrace, '') from import_error" >&2 || true
  exit 1
fi
P "update dag set is_paused = true where dag_id = '$SCHEDULED'" >/dev/null

PY=$(docker exec "$API_CTR" sh -c 'command -v python3.13 || command -v python3' | tr -d '\r')
CHILD="docker exec -i $API_CTR $PY /tmp/ti_mutation_child.py"

if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" RUST_TI_MUTATION_CHILD="$CHILD" \
    sh scripts/run-rust-server.sh > "$WORK/front.log" 2>&1 &)
  for _ in $(seq 1 150); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 2
  done
  if [ "$code" != "200" ]; then
    echo "the front door did not become healthy" >&2
    tail -30 "$WORK/front.log" >&2 || true
    exit 1
  fi
  BASE="http://localhost:18080"
  # The front door restarted them.
  $COMPOSE stop airflow-scheduler airflow-worker >/dev/null
  assert_stopped airflow-scheduler airflow-worker
fi

REST="$(cat .dev-token)"
trigger() {
  local dag="$1" run="$2" logical="$3"
  curl -sS -o "$WORK/trigger-$dag.json" -w '%{http_code}' -X POST \
    -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$run\",\"logical_date\":\"$logical\"}" \
    "$BASE/api/v2/dags/$dag/dagRuns"
}

status=$(trigger "$PROBE" mh_api_1 2026-12-01T00:00:00Z)
[ "$status" = "200" ] || { echo "API trigger failed: $status $(cat "$WORK/trigger-$PROBE.json")" >&2; exit 1; }

status=$(curl -sS -o "$WORK/backfill.json" -w '%{http_code}' -X POST \
  -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d "{\"dag_id\":\"$PROBE\",\"from_date\":\"2026-12-02T00:00:00Z\",\"to_date\":\"2026-12-04T00:00:00Z\"}" \
  "$BASE/api/v2/backfills")
[ "$status" = "200" ] || { echo "backfill failed: $status $(cat "$WORK/backfill.json")" >&2; exit 1; }

status=$(trigger "$BOOM" mh_boom_1 2026-12-01T00:00:00Z)
printf '### boom trigger status=%s\n' "$status"
printf '### boom runs=%s\n' "$(P "select count(*) from dag_run where dag_id = '$BOOM'")"

status=$(trigger "$IDENTITY" mh_identity_1 2026-12-01T00:00:00Z)
printf '### identity trigger status=%s\n' "$status"
printf '### identity runs=%s\n' "$(P "select count(*) from dag_run where dag_id = '$IDENTITY'")"

# Six distinct Dag versions in the one child of the front door, then the first again after its
# document was evicted: it must be re-sent, never fail.
for number in 1 2 3 4 5; do
  status=$(trigger "mutation_hook_extra_$number" "mh_extra_${number}_1" "2026-12-0${number}T00:00:00Z")
  [ "$status" = "200" ] || { echo "extra $number trigger failed: $status" >&2; exit 1; }
done
status=$(trigger "$PROBE" mh_api_2 2026-12-05T00:00:00Z)
[ "$status" = "200" ] || { echo "second API trigger failed: $status" >&2; exit 1; }

echo "### probe rows"
P "
  select 'ti|' || run_id || '|' || task_id || '|' || coalesce(operator, 'null') || '|' || try_number
         || '|' || coalesce(queue, 'null') || '|' || pool || '|'
         || coalesce(priority_weight::text, 'null') || '|' || max_tries || '|'
         || coalesce(state, 'null') || '|' || coalesce(encode(executor_config, 'hex'), 'null')
    from task_instance where dag_id = '$PROBE'
   order by run_id, task_id, region_index"

P "update dag set is_paused = false where dag_id = '$SCHEDULED'" >/dev/null
if [ "$MODE" = "--rust" ]; then
  RUST_TI_MUTATION_CHILD="$CHILD" sh scripts/run-rust-scheduler.sh --num-runs 6 \
    > "$WORK/scheduler.log" 2>&1 &
  SCHED=$!
else
  $COMPOSE start airflow-scheduler >/dev/null
fi
for _ in $(seq 1 60); do
  [ "$(P "select count(*) from dag_run where dag_id = '$SCHEDULED'")" != "0" ] && break
  sleep 2
done
if [ "$(P "select count(*) from dag_run where dag_id = '$SCHEDULED'")" = "0" ]; then
  echo "the scheduler created no run for $SCHEDULED" >&2
  tail -20 "$WORK/scheduler.log" >&2 2>/dev/null || true
  exit 1
fi
if [ "$MODE" = "--rust" ]; then
  wait "$SCHED" || true
  assert_stopped airflow-scheduler
  SCHED=""
else
  $COMPOSE stop airflow-scheduler >/dev/null
fi
echo "### scheduled rows"
P "
  select 'ti|' || task_id || '|' || coalesce(operator, 'null') || '|' || try_number
         || '|' || coalesce(queue, 'null') || '|' || pool || '|'
         || coalesce(priority_weight::text, 'null') || '|' || max_tries
    from task_instance where dag_id = '$SCHEDULED'
   order by task_id, region_index"

# Retry refresh at scheduling: the successor of a failed try is up_for_retry, and
# `schedule_tis` refreshes it from its task, which runs the hook again. The worker is stopped
# before the retry becomes due, so nothing after the refresh overwrites the row.
P "update dag set is_paused = true" >/dev/null
P "update dag set is_paused = false where dag_id = '$RETRY'" >/dev/null
$COMPOSE start airflow-worker >/dev/null
if [ "$MODE" = "--rust" ]; then
  # Starting the worker can bring the reference scheduler back: it must not do the retry.
  $COMPOSE stop airflow-scheduler >/dev/null 2>&1
  RUST_TI_MUTATION_CHILD="$CHILD" sh scripts/run-rust-scheduler.sh --num-runs 300 \
    > "$WORK/retry-scheduler.log" 2>&1 &
  SCHED=$!
else
  $COMPOSE start airflow-scheduler >/dev/null
fi
status=$(trigger "$RETRY" mh_retry_1 2026-12-01T00:00:00Z)
[ "$status" = "200" ] || { echo "retry trigger failed: $status" >&2; exit 1; }
seen_try2=
for _ in $(seq 1 120); do
  [ "$(P "select count(*) from task_instance where dag_id = '$RETRY' and run_id = 'mh_retry_1' and try_number = 2")" = "2" ] && { seen_try2=1; break; }
  sleep 2
done
if [ -z "$seen_try2" ]; then
  echo "retry try_number=2 never appeared" >&2
  P "select 'retry-state|' || task_id || '|' || try_number || '|' || coalesce(state,'null') || '|' || coalesce(queue,'null') from task_instance where dag_id = '$RETRY' and run_id = 'mh_retry_1' order by task_id, try_number" >&2
  exit 1
fi
$COMPOSE stop airflow-worker >/dev/null 2>&1 || true
seen_ready=
for _ in $(seq 1 60); do
  [ "$(P "select count(*) from task_instance where dag_id = '$RETRY' and run_id = 'mh_retry_1' and try_number = 2 and ((task_id = 'flaky' and state in ('scheduled', 'queued')) or (task_id = 'parked' and state = 'skipped'))")" = "2" ] && { seen_ready=1; break; }
  sleep 2
done
if [ "$MODE" = "--rust" ]; then
  if [ -n "$($COMPOSE ps -q --status running airflow-scheduler)" ]; then
    echo "the reference scheduler ran during the native retry section" >&2
    exit 1
  fi
  kill "$SCHED" 2>/dev/null || true
  wait "$SCHED" 2>/dev/null || true
  SCHED=""
else
  $COMPOSE stop airflow-scheduler >/dev/null
fi
if [ -z "$seen_ready" ]; then
  echo "retry try_number=2 never became scheduled/queued (flaky) and skipped (parked)" >&2
  [ ! -f "$WORK/retry-scheduler.log" ] || tail -40 "$WORK/retry-scheduler.log" >&2
  P "select 'retry-state|' || task_id || '|' || try_number || '|' || coalesce(state,'null') || '|' || coalesce(queue,'null') from task_instance where dag_id = '$RETRY' and run_id = 'mh_retry_1' order by task_id, try_number" >&2
  exit 1
fi
echo "### retry rows"
P "
  select 'retry|' || task_id || '|' || try_number || '|' || coalesce(state, 'null') || '|' || coalesce(queue, 'null') || '|' || pool || '|'
         || coalesce(priority_weight::text, 'null') || '|' || coalesce(encode(executor_config, 'hex'), 'null')
    from task_instance where dag_id = '$RETRY' and run_id = 'mh_retry_1'
   order by task_id, try_number"

if [ "$MODE" = "--rust" ] && [ -f "$FALLBACK_LOG" ]; then
  if grep -Eq 'mutation_hook|/backfills' "$FALLBACK_LOG"; then
    echo "a mutation hook case fell back to the original:" >&2
    cat "$FALLBACK_LOG" >&2
    exit 1
  fi
fi
