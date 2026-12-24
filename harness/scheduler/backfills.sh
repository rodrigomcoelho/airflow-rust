#!/usr/bin/env bash
# The scheduler and the backfill: a queued backfill's runs start only while the backfill is not
# paused and within its `max_active_runs`; once they finish, the backfill gets `completed_at`.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
BASE="http://localhost:8080"
TOKEN="$(cat .dev-token)"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
cleanup() {
  pkill -f "airflow-scheduler" 2>/dev/null || true
  pkill -f "airflow-worker" 2>/dev/null || true
  pkill -f "airflow-triggerer" 2>/dev/null || true
  pkill -f "airflow-execution" 2>/dev/null || true
  rm -f dags/backfill_probe.py
  $COMPOSE start airflow-scheduler airflow-worker airflow-triggerer >/dev/null 2>&1 || true
}
trap cleanup EXIT

# The probe exists before the reset; the DAG stays paused while the backfill is created and the
# backfill is paused before the DAG is unpaused, so the scheduler's filter is deterministic.
cp harness/scheduler/fixtures/backfill_probe.py dags/backfill_probe.py
sh scripts/db-reset.sh >/dev/null
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from dag where dag_id = 'backfill_probe'")" = "1" ] && break
  sleep 2
done

if [ "$MODE" = "--rust" ]; then
  $COMPOSE stop airflow-scheduler airflow-worker airflow-triggerer >/dev/null 2>&1 || true
  pkill -f "airflow-scheduler" 2>/dev/null || true
  pkill -f "airflow-worker" 2>/dev/null || true
  pkill -f "airflow-triggerer" 2>/dev/null || true
  pkill -f "airflow-execution" 2>/dev/null || true
  (sh scripts/run-rust-execution.sh > /tmp/backfill-execution.log 2>&1 &)
  for _ in $(seq 1 30); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18093/execution/health || true)
    [ "$code" = "200" ] && break
    sleep 1
  done
  (sh scripts/run-rust-scheduler.sh > /tmp/backfill-scheduler.log 2>&1 &)
  (RUST_WORKER_EXECUTION_URL="http://host.docker.internal:18093/execution/" \
    target/debug/airflow-worker > /tmp/backfill-worker.log 2>&1 &)
  (sh scripts/run-rust-triggerer.sh > /tmp/backfill-triggerer.log 2>&1 &)
  sleep 3
fi

BACKFILL=$(curl -sS -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"dag_id":"backfill_probe","from_date":"2026-11-18T00:00:00Z","to_date":"2026-11-20T00:00:00Z","max_active_runs":1}' \
  "$BASE/api/v2/backfills")
ID=$(echo "$BACKFILL" | .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["id"])')
[ -n "$ID" ] || { echo "backfill not created: $BACKFILL" >&2; exit 1; }
curl -sS -o /dev/null -X PUT -H "Authorization: Bearer $TOKEN" "$BASE/api/v2/backfills/$ID/pause"
curl -sS -o /dev/null -X PATCH -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"is_paused":false}' "$BASE/api/v2/dags/backfill_probe"
sleep 5

printf '### paused\n'
psql_q "select is_paused::text from backfill where id = $ID"
psql_q "select state || '|' || count(*) from dag_run where backfill_id = $ID group by state order by state"

curl -sS -o /dev/null -X PUT -H "Authorization: Bearer $TOKEN" "$BASE/api/v2/backfills/$ID/unpause"
for _ in $(seq 1 150); do
  done=$(psql_q "select (completed_at is not null)::text from backfill where id = $ID")
  [ "$done" = "true" ] && break
  sleep 2
done

printf '### backfill\n'
psql_q "select (completed_at is not null)::text || '|' || max_active_runs || '|' || is_paused::text
           from backfill where id = $ID"
printf '### runs\n'
psql_q "select run_id || '|' || run_type || '|' || state from dag_run where backfill_id = $ID order by logical_date"
printf '### associations\n'
psql_q "select sort_ordinal || '|' || (dag_run_id is not null)::text || '|' || coalesce(exception_reason, '-')
           from backfill_dag_run where backfill_id = $ID order by sort_ordinal"
printf '### tis\n'
psql_q "select state || '|' || count(*) from task_instance
         where run_id in (select run_id from dag_run where backfill_id = $ID)
         group by state order by state"
