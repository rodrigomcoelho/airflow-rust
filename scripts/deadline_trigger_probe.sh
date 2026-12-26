#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
PRETTY=$(printf '%s' '{"callback_path":"scripts.deadline_callback_probe.notify","callback_kwargs":{"context":{"dag_run":{"dag_run_id":"probe"},"deadline":{"id":"d","deadline_time":{"__classname__":"datetime.datetime","__version__":2,"__data__":{"timestamp":1795618308.899742,"tz":{"__classname__":"builtins.tuple","__version__":1,"__data__":["UTC","pendulum.tz.timezone.Timezone",1,true]}}}}}}}')
pkill -f "airflow-triggerer" 2>/dev/null || true
$COMPOSE stop airflow-triggerer >/dev/null 2>&1 || true
psql_q "delete from deadline where callback_id in (select id from callback where trigger_id is not null); delete from callback where trigger_id is not null" >/dev/null
psql_q "delete from trigger where classpath = 'airflow.triggers.callback.CallbackTrigger'" >/dev/null
psql_q "with t as (insert into trigger (classpath, kwargs, queue, created_date)
                 values ('airflow.triggers.callback.CallbackTrigger', \$\$${PRETTY}\$\$, null, now())
                 returning id)
         insert into callback (id, type, fetch_method, data, state, priority_weight, created_at, trigger_id)
         select '01a21331-0000-7000-8000-000000000001', 'triggerer', 'import_path', '{}', 'queued', 1, now(), id from t" >/dev/null
TRIGGER=$(psql_q "select trigger_id from callback where id = '01a21331-0000-7000-8000-000000000001'")
rm -f /tmp/deadline_probe.json
LOG_DIR=$(mktemp -d)
pkill -f "airflow-triggerer" 2>/dev/null || true
(RUST_DEADLINE_PROBE=/tmp/deadline_probe.json AIRFLOW__LOGGING__BASE_LOG_FOLDER="$LOG_DIR" \
  sh scripts/run-rust-triggerer.sh > /tmp/deadline-triggerer.log 2>&1 &)
for _ in $(seq 1 30); do
  [ -f /tmp/deadline_probe.json ] && break
  sleep 1
done
sleep 2
pkill -f "airflow-triggerer" 2>/dev/null || true
$COMPOSE start airflow-triggerer >/dev/null 2>&1 || true
printf 'probe='; cat /tmp/deadline_probe.json 2>/dev/null || echo missing; echo
printf 'callback='; psql_q "select state || '|' || coalesce(output, '-') || '|' || (trigger_id is null) from callback where id = '01a21331-0000-7000-8000-000000000001'"
printf 'trigger='; psql_q "select triggerer_id is not null from trigger where id = $TRIGGER"
# The callback ran in the triggerer: its own log file holds its line, under the callback folder.
callback_log=$(find "$LOG_DIR" -name callback.log 2>/dev/null | head -1)
callback_lines=$(grep -c 'deadline callback ran' "$callback_log" 2>/dev/null || true)
printf 'callback-log=%s\n' "${callback_lines:-0}"
rm -rf "$LOG_DIR"
[ -s /tmp/deadline_probe.json ]
[ "${callback_lines:-0}" = "1" ]
[ "$(psql_q "select state || '|' || coalesce(output, '-') || '|' || (trigger_id is null) from callback where id = '01a21331-0000-7000-8000-000000000001'")" = "success|probe-ok|true" ]
