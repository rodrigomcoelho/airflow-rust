#!/usr/bin/env bash
# Task logs: the NDJSON and JSON bodies over a frozen log file, the no-log messages, the route's
# 404/422/406 and the shapes the unit declines to the reference (token, running task, missing or
# rotated file, custom template, region parameter).
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f docker-compose.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
BASE="http://localhost:8080"
if [ "$MODE" = "--rust" ]; then
  pkill -f "run-original-stack" 2>/dev/null || true
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/logs-front-harness.log 2>&1 &)
  for _ in $(seq 1 90); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 2
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
  BASE="http://localhost:18080"
fi
cleanup() {
  pkill -f "run-original-stack" 2>/dev/null || true
  psql_q "update log_template set filename='dag_id={{ ti.dag_id }}/run_id={{ ti.run_id }}/task_id={{ ti.task_id }}/{% if ti.map_index >= 0 %}map_index={{ ti.map_index }}/{% endif %}attempt={{ try_number|default(ti.try_number) }}.log' where id=2" >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
REST="$(cat rust/.dev-token)"
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"logs_1","logical_date":"2026-11-19T00:00:00Z"}' \
  "$BASE/api/v2/dags/canary/dagRuns"
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from task_instance where run_id='logs_1' and task_id in ('bash','consume') and state='success'")" = "2" ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from task_instance where run_id='logs_1' and task_id in ('bash','consume') and state='success'")" = "2" ] || {
  echo "the canary tasks did not finish" >&2; exit 1; }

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
miss() {
  psql_q "update task_instance set try_number=0, state='$2', updated_at='2026-11-19T00:00:00Z'
           where dag_id='canary' and run_id='logs_1' and task_id='$1'" >/dev/null
  printf '### try0 %s %s\n' "$1" "$2"
  curl -sS -o /tmp/logs-body.json -w 'status=%{http_code}\n' -H "Authorization: Bearer $REST" "$BASE$3/logs/0"
  cat /tmp/logs-body.json
  echo
  curl -sS -o /tmp/logs-body.json -w 'status=%{http_code}\n' -H "Authorization: Bearer $REST" \
    -H 'Accept: application/x-ndjson' "$BASE$3/logs/0"
  cat /tmp/logs-body.json
  echo
  psql_q "update task_instance set try_number=1, state='success' where dag_id='canary' and run_id='logs_1' and task_id='$1'" >/dev/null
}
hit() {
  local accept="$1" url="$2"
  printf '### %s [%s]\n' "$url" "$accept"
  if [ -n "$accept" ]; then
    curl -sS -o /tmp/logs-body.json -w 'status=%{http_code}\n' -H "Authorization: Bearer $REST" \
      -H "Accept: $accept" "$BASE$url"
  else
    curl -sS -o /tmp/logs-body.json -w 'status=%{http_code}\n' -H "Authorization: Bearer $REST" "$BASE$url"
  fi
  cat /tmp/logs-body.json
  echo
}

{
  hit '' "$TI/logs/1"
  hit 'application/x-ndjson' "$TI/logs/1"
  hit 'text/html' "$TI/logs/1"
  hit '' "$TI/externalLogUrl/1"
  hit '' "$TI/externalLogUrl/0"
  hit '' "$TI/logs/x"
  hit '' "$TI/logs/-1"
  hit '' '/api/v2/dags/canary/dagRuns/logs_1/taskInstances/nope/logs/1'
  hit '' "$TI/logs/1?token=abc"
  hit '' "$TI/logs/1?map_index=0"
  hit '' "$TI/logs/1?full_content=true"
  hit '' "$TI/logs/1?full_content=maybe"

  miss bash skipped "$TI"
  miss consume upstream_failed '/api/v2/dags/canary/dagRuns/logs_1/taskInstances/consume'

  # Declined shapes keep the reference: a running task reads served logs, a missing file falls
  # back to the worker, a rotated file is interleaved and a custom template is rendered by Jinja.
  psql_q "update task_instance set state='running' where dag_id='canary' and run_id='logs_1' and task_id='bash'" >/dev/null
  hit '' "$TI/logs/1"
  psql_q "update task_instance set state='success' where dag_id='canary' and run_id='logs_1' and task_id='bash'" >/dev/null

  mv "$LOG" /tmp/logs-attempt.log
  hit '' "$TI/logs/1"
  mv /tmp/logs-attempt.log "$LOG"

  cp "$LOG" "$LOG.1"
  hit '' "$TI/logs/1"
  rm "$LOG.1"

  psql_q "update log_template set filename='custom/{{ ti.dag_id }}.log' where id=2" >/dev/null
  hit '' "$TI/logs/1"
  psql_q "update log_template set filename='dag_id={{ ti.dag_id }}/run_id={{ ti.run_id }}/task_id={{ ti.task_id }}/{% if ti.map_index >= 0 %}map_index={{ ti.map_index }}/{% endif %}attempt={{ try_number|default(ti.try_number) }}.log' where id=2" >/dev/null
} > /tmp/logs-out.txt
cat /tmp/logs-out.txt
