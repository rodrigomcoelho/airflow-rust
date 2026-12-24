#!/usr/bin/env bash
# U9: a draining DAG becomes paused once its last unfinished run ends, and logs `drain_completed`.
# Usage: harness/scheduler/drain.sh [original|--rust]
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
TOKEN="$(cat .dev-token)"

psql_q() {
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null
}

state() {
  psql_q "select is_paused::text || '|' || is_draining::text from dag where dag_id = 'canary'; select count(*) from log where dag_id = 'canary' and event = 'drain_completed'"
}

sh scripts/db-reset.sh >/dev/null
psql_q "update dag set is_paused = false where dag_id = 'canary'" >/dev/null

if [ "$MODE" = "--rust" ]; then
  $COMPOSE stop airflow-scheduler >/dev/null 2>&1 || true
  pkill -f "airflow-scheduler" 2>/dev/null || true
  (sh scripts/run-rust-scheduler.sh > /tmp/scheduler-drain.log 2>&1 &)
else
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
fi
sleep 2

# A run in `queued`/`running` must hold the drain open.
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"drain_1","logical_date":"2026-11-19T00:00:00Z"}' \
  http://localhost:8080/api/v2/dags/canary/dagRuns
psql_q "update dag_run set state = 'running', start_date = now() where dag_id = 'canary' and run_id = 'drain_1'; update dag set is_draining = true where dag_id = 'canary'" >/dev/null
sleep 7
BLOCKED="$(state)"

psql_q "update dag_run set state = 'success', end_date = now() where dag_id = 'canary' and run_id = 'drain_1'" >/dev/null
sleep 7
DRAINED="$(state)"

echo "blocked=$BLOCKED"
echo "drained=$DRAINED"
[ "$BLOCKED" = "false|true
0" ] || { echo "drain should wait for the unfinished run" >&2; exit 1; }
[ "$DRAINED" = "true|false
1" ] || { echo "drain should finish into paused and log once" >&2; exit 1; }
echo "DRAIN MATCHES"
