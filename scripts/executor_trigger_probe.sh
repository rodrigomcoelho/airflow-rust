#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
DATA='{"__var": {"path": "scripts.executor_callback_probe.notify", "executor": null, "dag_id": "deadlines_probe", "kwargs": {"__var": {"context": {"__var": {"dag_run": {"__var": {"dag_run_id": "probe"}, "__type": "dict"}, "deadline": {"__var": {"id": "d"}, "__type": "dict"}}, "__type": "dict"}}, "__type": "dict"}, "kwargs_encoding": "serde", "prefix": "deadline_alerts"}, "__type": "dict"}'
pkill -f "airflow-scheduler" 2>/dev/null || true
pkill -f "airflow-worker" 2>/dev/null || true
$COMPOSE stop airflow-scheduler airflow-worker airflow-triggerer >/dev/null 2>&1 || true
psql_q "delete from callback where type='executor' and id = '01a21331-0000-7000-8000-000000000002'" >/dev/null
psql_q "insert into callback (id, type, fetch_method, data, state, priority_weight, created_at, trigger_id) values ('01a21331-0000-7000-8000-000000000002', 'executor', 'import_path', \$\$${DATA}\$\$, 'pending', 1, now(), null)" >/dev/null
rm -f /tmp/executor_probe.json
(RUST_EXECUTOR_PROBE=/tmp/executor_probe.json sh scripts/run-rust-scheduler.sh > /tmp/executor-probe-scheduler.log 2>&1 &)
for _ in $(seq 1 30); do
  [ -f /tmp/executor_probe.json ] && break
  sleep 1
done
sleep 2
pkill -f "airflow-scheduler" 2>/dev/null || true
$COMPOSE start airflow-scheduler airflow-worker airflow-triggerer >/dev/null 2>&1 || true
printf 'probe='; cat /tmp/executor_probe.json 2>/dev/null || echo missing; echo
printf 'callback='; psql_q "select state || '|' || coalesce(output, '-') from callback where id = '01a21331-0000-7000-8000-000000000002'"
[ -s /tmp/executor_probe.json ]
[ "$(psql_q "select state || '|' || coalesce(output, '-') from callback where id = '01a21331-0000-7000-8000-000000000002'")" = "success|-" ]
