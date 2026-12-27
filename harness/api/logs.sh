#!/usr/bin/env bash
# Task logs: the NDJSON and JSON bodies and NDJSON continuation header over a frozen log file, the
# no-log messages, the route's 404/422/406, a rotated file, mapped and loop-region tries (real
# worker files under their region address), custom Jinja and str.format templates, logs from the
# real worker and triggerer log servers (served, 404, empty hostname, unresolvable host, running
# with a continuation token, triggerer suffix and no-job fallback), continuation token input,
# externalLogUrl scope errors and the shapes the unit declines to the reference (format spec).
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/reference.sh
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
# The log servers both stacks call on `localhost` (harness/api/compose.log-server.yaml).
LOG_SERVER="$COMPOSE -f harness/api/compose.log-server.yaml"
mkdir -p logs/.served logs/.triggered
$LOG_SERVER up -d --wait airflow-apiserver airflow-log-server airflow-trigger-log-server >/dev/null 2>&1
export AIRFLOW__LOGGING__WORKER_LOG_SERVER_PORT=18793
export AIRFLOW__LOGGING__TRIGGER_LOG_SERVER_PORT=18794
BASE="http://localhost:8080"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  # Forward to the running reference instead of re-upping compose, which would drop the overlay.
  (PORT=18080 RUST_ORIGINAL_COMMAND="python3 scripts/port-forward.py {port} 127.0.0.1 8080" \
    sh scripts/run-rust-server.sh > /tmp/logs-front-harness.log 2>&1 &)
  for _ in $(seq 1 90); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 2
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
  BASE="http://localhost:18080"
fi
cleanup() {
  kill_own target/debug/run-original-stack
  rm -rf logs/custom logs/.served logs/.triggered
  # Put the api-server back without the log servers' ports and settings.
  $LOG_SERVER rm -sf airflow-log-server airflow-trigger-log-server >/dev/null 2>&1 || true
  $COMPOSE start airflow-triggerer >/dev/null 2>&1 || true
  $COMPOSE up -d --wait airflow-apiserver >/dev/null 2>&1 || true
  psql_q "update log_template set filename='dag_id={{ ti.dag_id }}/run_id={{ ti.run_id }}/task_id={{ ti.task_id }}/{% if ti.map_index >= 0 %}map_index={{ ti.map_index }}/{% endif %}attempt={{ try_number|default(ti.try_number) }}.log' where id=2" >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
REST="$(cat .dev-token)"
# A seed made on a clean stack has every Dag paused, and a paused Dag's run never starts.
psql_q "update dag set is_paused = false where dag_id = 'canary'" >/dev/null
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"logs_1","logical_date":"2026-11-19T00:00:00Z"}' \
  "$BASE/api/v2/dags/canary/dagRuns"
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from task_instance where run_id='logs_1' and task_id in ('bash','consume') and state='success'")" = "2" ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from task_instance where run_id='logs_1' and task_id in ('bash','consume') and state='success'")" = "2" ] || {
  echo "the canary tasks did not finish" >&2; exit 1; }

# Mapped and loop tries: the scheduler expands them and the worker writes each log under the
# address 3.4.1 renders, so a native read proves the same path.
run_example() {
  # The log folder outlives db-reset: a rerun would append to the previous tries' files.
  rm -rf "logs/dag_id=$1/run_id=$2"
  psql_q "update dag set is_paused=false where dag_id='$1'" >/dev/null
  curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$2\",\"logical_date\":\"2026-11-19T00:00:00Z\"}" \
    "http://localhost:8080/api/v2/dags/$1/dagRuns"
  for _ in $(seq 1 120); do
    [ "$(psql_q "select count(*) from task_instance where dag_id='$1' and run_id='$2' and task_id='$3' and state='success'")" -ge 3 ] && break
    sleep 2
  done
  [ "$(psql_q "select count(*) from task_instance where dag_id='$1' and run_id='$2' and task_id='$3' and state='success'")" -ge 3 ] || {
    echo "$1 did not finish" >&2; exit 1; }
  # Keep each file where the worker put it, with frozen content so both modes read the same bytes.
  find "logs/dag_id=$1/run_id=$2" -name 'attempt=*.log' | while read -r file; do
    printf '{"timestamp":"2026-11-19T00:00:01Z","event":"%s"}\n' "${file#logs/}" > "$file"
  done
}
run_example example_task_state_store_mapped mapped_1 process_table
run_example fixed_task_loop loop_1 accumulate.increment
MAPPED='/api/v2/dags/example_task_state_store_mapped/dagRuns/mapped_1/taskInstances/process_table'
MAPPED_REGION="$(psql_q "select region_id from task_instance where dag_id='example_task_state_store_mapped'
                           and run_id='mapped_1' and task_id='process_table' and region_index=1 limit 1")"
LOOP='/api/v2/dags/fixed_task_loop/dagRuns/loop_1/taskInstances/accumulate.increment'
LOOP_REGION="$(psql_q "select region_id from task_instance where dag_id='fixed_task_loop'
                         and run_id='loop_1' and task_id='accumulate.increment' and region_index=1 limit 1")"
[ -n "$MAPPED_REGION" ] && [ -n "$LOOP_REGION" ] || { echo "the example tries have no region" >&2; exit 1; }

LOG='logs/dag_id=canary/run_id=logs_1/task_id=bash/attempt=1.log'
cat > "$LOG" <<'EOF'
{"timestamp":"2026-11-19T00:00:02.500000Z","level":"info","event":"second","z":1,"a":2,"ti_id":"fixture"}
{"timestamp":"2026-11-19T00:00:01Z","event":"first"}
{"level":"warning","event":"no timestamp"}
plain line without timestamp
[2026-11-19T00:00:03Z] plain with stamp
{"timestamp":null,"event":"null timestamp"}
{"timestamp":"2026-11-19T00:00:02.500000Z","level":"info","event":"duplicate","z":1,"a":2,"ti_id":"fixture"}
{"timestamp":"2026-11-19T00:00:02.500000Z","level":"info","event":"duplicate","z":1,"a":2,"ti_id":"fixture"}
{"event":"unicode é","n":1.5}
{"n":1}
EOF

TI='/api/v2/dags/canary/dagRuns/logs_1/taskInstances/bash'
header_token() {
  local token
  token=$(grep -i '^airflow-continuation-token:' /tmp/logs-headers.txt | tail -1 | sed 's/^[^:]*: *//' | tr -d '\r' || true)
  [ -z "$token" ] || printf 'header-token=%s\n' "$token"
}
miss() {
  psql_q "update task_instance set try_number=0, state='$2', updated_at='2026-11-19T00:00:00Z'
           where dag_id='canary' and run_id='logs_1' and task_id='$1'" >/dev/null
  printf '### try0 %s %s\n' "$1" "$2"
  curl -sS -o /tmp/logs-body.json -D /tmp/logs-headers.txt -w 'status=%{http_code}\n' -H "Authorization: Bearer $REST" "$BASE$3/logs/0"
  cat /tmp/logs-body.json
  echo
  header_token
  curl -sS -o /tmp/logs-body.json -D /tmp/logs-headers.txt -w 'status=%{http_code}\n' -H "Authorization: Bearer $REST" \
    -H 'Accept: application/x-ndjson' "$BASE$3/logs/0"
  cat /tmp/logs-body.json
  echo
  header_token
  psql_q "update task_instance set try_number=1, state='success' where dag_id='canary' and run_id='logs_1' and task_id='$1'" >/dev/null
}
hit() {
  local accept="$1" url="$2"
  # Region ids change every run; the echoed URL names them generically.
  printf '### %s [%s]\n' "$(printf '%s' "$url" | sed -E 's/region_id=[0-9a-f-]{36}/region_id=<region>/')" "$accept"
  if [ -n "$accept" ]; then
    curl -sS -o /tmp/logs-body.json -D /tmp/logs-headers.txt -w 'status=%{http_code}\n' -H "Authorization: Bearer $REST" \
      -H "Accept: $accept" "$BASE$url"
  else
    curl -sS -o /tmp/logs-body.json -D /tmp/logs-headers.txt -w 'status=%{http_code}\n' -H "Authorization: Bearer $REST" "$BASE$url"
  fi
  cat /tmp/logs-body.json
  echo
  header_token
}

# A pinned template and the file it names, with frozen content.
tmpl() {
  psql_q "update log_template set filename='$1' where id=2" >/dev/null
  mkdir -p "$(dirname "logs/$2")"
  printf '{"timestamp":"2026-11-19T00:00:01Z","event":"custom %s"}\n' "$2" > "logs/$2"
  hit '' "$3"
  rm -f "logs/$2"
}

{
  hit '' "$TI/logs/1"
  hit 'application/x-ndjson' "$TI/logs/1"
  hit 'text/html' "$TI/logs/1"
  hit '' "$TI/externalLogUrl/1"
  hit '' "$TI/externalLogUrl/0"
  hit '' "$TI/externalLogUrl/x"
  hit '' "$TI/externalLogUrl/1?map_index=0"
  hit '' "$TI/externalLogUrl/1?map_index=-2"
  hit '' "$TI/externalLogUrl/1?region_index=0"
  hit '' "$TI/externalLogUrl/0?map_index=0"
  hit '' "$TI/externalLogUrl/x?region_index=x"
  hit '' "$MAPPED/externalLogUrl/1?map_index=0"
  hit '' "$MAPPED/externalLogUrl/1?region_id=$MAPPED_REGION&region_index=1"
  hit '' "$MAPPED/externalLogUrl/1?map_index=99"
  hit '' "$TI/logs/x"
  hit '' "$TI/logs/-1"
  hit '' '/api/v2/dags/canary/dagRuns/logs_1/taskInstances/nope/logs/1'
  hit '' "$TI/logs/1?token=abc"
  hit '' "$TI/logs/1?map_index=0"
  hit '' "$TI/logs/1?full_content=true"
  hit '' "$TI/logs/1?full_content=maybe"

  hit '' "$TI/logs/1?map_index=-2"
  hit '' "$TI/logs/x?full_content=maybe&region_index=x"
  hit '' "$TI/logs/1?region_index=0"
  # Once the scope parameters parse, the scope's own errors come before the route's.
  hit '' "$TI/logs/x?map_index=-2"
  hit '' "$TI/logs/1?map_index=-2&full_content=maybe"
  hit '' "$TI/logs/x?region_index=0"

  hit '' "$MAPPED/logs/1?map_index=0"
  hit 'application/x-ndjson' "$MAPPED/logs/1?region_id=$MAPPED_REGION&region_index=1"
  hit '' "$MAPPED/logs/1?map_index=99"
  hit '' "$MAPPED/logs/x?map_index=99"
  hit '' "$MAPPED/logs/1"
  hit '' "$LOOP/logs/1?region_id=$LOOP_REGION&region_index=1"
  hit 'application/x-ndjson' "$LOOP/logs/1?region_id=$LOOP_REGION&region_index=2"
  hit '' "$LOOP/logs/1"

  miss bash skipped "$TI"
  miss consume upstream_failed '/api/v2/dags/canary/dagRuns/logs_1/taskInstances/consume'

  # The worker log server: 3.4.1 calls it for a running or deferred try, and for a finished one
  # (or one waiting to retry) without a local file. It serves logs/.served, apart from the local log.
  SERVED="logs/.served/${LOG#logs/}"
  mkdir -p "$(dirname "$SERVED")"
  cat > "$SERVED" <<'EOF2'
{"timestamp":"2026-11-19T00:00:01.500000Z","event":"served between"}
{"timestamp":"2026-11-19T00:00:01Z","event":"first"}
[2026-11-19T00:00:04Z] served plain
EOF2
  bash_ti() {
    psql_q "update task_instance set state=$1, hostname=$2 where dag_id='canary' and run_id='logs_1' and task_id='bash'" >/dev/null
  }
  bash_ti "'running'" "'localhost'"
  hit '' "$TI/logs/1"
  LIVE_TOKEN="$(sed -E 's/.*"continuation_token":"([^"]+)".*/\1/' /tmp/logs-body.json)"
  [ -n "$LIVE_TOKEN" ] && [ "$LIVE_TOKEN" != "${LIVE_TOKEN#*.}" ] || {
    echo "the running response carried no continuation token" >&2; exit 1; }
  hit 'application/x-ndjson' "$TI/logs/1"
  hit 'application/x-ndjson' "$TI/logs/1?full_content=true"
  hit '' "$TI/logs/1?token=$LIVE_TOKEN"
  hit 'application/x-ndjson' "$TI/logs/1?token=$LIVE_TOKEN"
  hit '' "$TI/logs/1?token="
  bash_ti "'deferred'" "'localhost'"
  hit '' "$TI/logs/1"
  bash_ti "'running'" "''"
  hit '' "$TI/logs/1"
  mv "$LOG" /tmp/logs-attempt.log
  bash_ti "'success'" "'localhost'"
  hit '' "$TI/logs/1"
  bash_ti "'up_for_retry'" "'localhost'"
  hit '' "$TI/logs/1"
  bash_ti "'queued'" "'localhost'"
  hit '' "$TI/logs/1"
  bash_ti "'success'" "'logs-harness.invalid'"
  hit '' "$TI/logs/1"
  bash_ti "'failed'" "null"
  hit '' "$TI/logs/1"
  rm "$SERVED"
  bash_ti "'success'" "'localhost'"
  hit '' "$TI/logs/1"
  mv /tmp/logs-attempt.log "$LOG"
  bash_ti "'success'" "null"

  # The triggerer log server: a try with a triggerer job reads the triggerer's port with the
  # `.trigger.<job>.log` suffix; a trigger without a job yet stays on the worker path. Synthetic
  # rows keep the job id fixed so both runs print the same source URL; the live triggerer is
  # stopped so it does not clean or claim those rows.
  $COMPOSE stop airflow-triggerer >/dev/null 2>&1 || true
  TRIGGER_JOB=999001
  MISSING_TRIGGER_JOB=999002
  psql_q "insert into job (id, state, job_type, hostname, start_date, latest_heartbeat, unixname) values ($TRIGGER_JOB, 'running', 'TriggererJob', 'localhost', now(), now(), 'airflow'), ($MISSING_TRIGGER_JOB, 'running', 'TriggererJob', 'localhost', now(), now(), 'airflow')" >/dev/null
  # Attach the trigger in the same statement: the scheduler deletes unreferenced trigger rows.
  TRIGGER_ROW="$(psql_q "with t as (insert into trigger (classpath, kwargs, created_date, triggerer_id) values ('harness', '{}', now(), $TRIGGER_JOB) returning id), u as (update task_instance set trigger_id=(select id from t) where dag_id='canary' and run_id='logs_1' and task_id='bash' returning trigger_id) select trigger_id from u")"
  [ -n "$TRIGGER_ROW" ] || { echo "the synthetic trigger was not attached" >&2; exit 1; }
  bash_trigger() {
    psql_q "update task_instance set state=$1, hostname=$2 where dag_id='canary' and run_id='logs_1' and task_id='bash'" >/dev/null
  }
  TRIGGER_SERVED="logs/.triggered/${LOG#logs/}.trigger.${TRIGGER_JOB}.log"
  mkdir -p "$(dirname "$TRIGGER_SERVED")"
  cat > "$TRIGGER_SERVED" <<'EOF3'
{"timestamp":"2026-11-19T00:00:01.500000Z","event":"trigger served between"}
{"timestamp":"2026-11-19T00:00:01Z","event":"trigger first"}
[2026-11-19T00:00:04Z] trigger plain
EOF3
  # Keep the try DEFERRED while the trigger is linked: the reference triggerer clears trigger_id
  # on every non-deferred task instance (`Trigger.clean_unused`).
  bash_trigger "'deferred'" "'localhost'"
  hit '' "$TI/logs/1"
  hit 'application/x-ndjson' "$TI/logs/1"
  mv "$LOG" /tmp/logs-attempt.log
  bash_trigger "'deferred'" "'localhost'"
  hit '' "$TI/logs/1"
  # A job whose trigger log file does not exist gives the deterministic 404 fallback.
  psql_q "update trigger set triggerer_id=$MISSING_TRIGGER_JOB where id=$TRIGGER_ROW" >/dev/null
  bash_trigger "'deferred'" "null"
  hit '' "$TI/logs/1"
  psql_q "update job set hostname='' where id=$MISSING_TRIGGER_JOB" >/dev/null
  bash_trigger "'deferred'" "null"
  hit '' "$TI/logs/1"
  psql_q "update job set hostname='logs-harness.invalid' where id=$MISSING_TRIGGER_JOB" >/dev/null
  bash_trigger "'deferred'" "null"
  hit '' "$TI/logs/1"
  psql_q "update job set hostname='localhost' where id=$MISSING_TRIGGER_JOB" >/dev/null
  psql_q "update trigger set triggerer_id=null where id=$TRIGGER_ROW" >/dev/null
  mkdir -p "$(dirname "$SERVED")"
  printf '{"timestamp":"2026-11-19T00:00:02Z","event":"worker path for trigger"}\n' > "$SERVED"
  bash_trigger "'deferred'" "'localhost'"
  hit '' "$TI/logs/1"
  rm "$SERVED"
  mv /tmp/logs-attempt.log "$LOG"
  psql_q "update task_instance set trigger_id=null, state='success', hostname=null where dag_id='canary' and run_id='logs_1' and task_id='bash'" >/dev/null
  $COMPOSE start airflow-triggerer >/dev/null 2>&1 || true

  cp "$LOG" "$LOG.1"
  hit '' "$TI/logs/1"
  rm "$LOG.1"

  # Custom templates: Jinja (filters, a string method, Python's None), str.format, a template that
  # places log_position itself, and a format spec, which still proxies.
  tmpl 'custom/{{ ti.dag_id|upper }}/{{ ti.run_id.replace("_", "-") }}/{% if ti.map_index >= 0 %}m{{ ti.map_index }}/{% endif %}{{ ts }}/{{ ti.pool }}-{{ ti.rendered_map_index }}-{{ try_number }}.log' \
    'custom/CANARY/logs-1/2026-11-19T00:00:00+00:00/default_pool-None-1.log' "$TI/logs/1"
  tmpl 'custom/{dag_id}/{run_id}/{logical_date}/{try_number}.log' \
    'custom/canary/logs_1/2026-11-19T00:00:00+00:00/1.log' "$TI/logs/1"
  tmpl 'custom/{{ ti.dag_id }}/{{ log_position }}/{{ try_number }}.log' \
    'custom/fixed_task_loop/pass=1/1.log' "$LOOP/logs/1?region_id=$LOOP_REGION&region_index=1"
  # The one request proxied by design (format spec): check the log around it, so that the same
  # path proxied anywhere else still fails.
  assert_native
  tmpl 'custom/{dag_id}/{try_number:03d}.log' 'custom/canary/001.log' "$TI/logs/1"
  assert_native "GET $TI/logs/1"
  : > "$RUST_FALLBACK_LOG"
  psql_q "update log_template set filename='dag_id={{ ti.dag_id }}/run_id={{ ti.run_id }}/task_id={{ ti.task_id }}/{% if ti.map_index >= 0 %}map_index={{ ti.map_index }}/{% endif %}attempt={{ try_number|default(ti.try_number) }}.log' where id=2" >/dev/null
} > /tmp/logs-out.txt
cat /tmp/logs-out.txt
assert_native
