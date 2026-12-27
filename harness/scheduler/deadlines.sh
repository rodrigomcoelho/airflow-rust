#!/usr/bin/env bash
# A missed deadline: the scheduler marks it `missed`, queues the triggerer callback (the callback
# data grows the serde context) and creates the CallbackTrigger row; the executor callback only
# becomes `pending`. The triggerer is stopped so the trigger rows stay put.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/reference.sh
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
BASE="http://localhost:8080"
cleanup() {
  pkill -f "airflow-scheduler" 2>/dev/null || true
  kill_own target/debug/run-original-stack
  rm -f dags/deadlines_probe.py
  $COMPOSE start airflow-scheduler airflow-triggerer >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
rm -f dags/deadlines_probe.py
cp harness/api/fixtures/deadlines_probe.py dags/deadlines_probe.py
for _ in $(seq 1 60); do
  $COMPOSE exec -T airflow-dag-processor airflow dags reserialize >/dev/null 2>&1 || true
  [ "$(psql_q "select count(*) from dag where dag_id = 'deadlines_probe'")" = "1" ] && break
  sleep 5
done
[ "$(psql_q "select count(*) from dag where dag_id = 'deadlines_probe'")" = "1" ] || {
  echo "deadlines_probe was not parsed" >&2
  exit 1
}
$COMPOSE stop airflow-triggerer >/dev/null
REST="$(cat .dev-token)"

if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/deadlines-front.log 2>&1 &)
  for _ in $(seq 1 90); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 2
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
  BASE="http://localhost:18080"
  $COMPOSE stop airflow-scheduler airflow-triggerer >/dev/null
  assert_stopped airflow-scheduler airflow-triggerer
  pkill -f "airflow-scheduler" 2>/dev/null || true
  (sh scripts/run-rust-scheduler.sh > /tmp/deadlines-scheduler.log 2>&1 &)
  sleep 3
fi

create() {
  local dag="$1" run="$2" logical="$3"
  curl -sS -o /dev/null -w "create $run=%{http_code}\n" -X POST \
    -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$run\",\"logical_date\":\"$logical\"}" \
    "$BASE/api/v2/dags/$dag/dagRuns"
}

{
  create deadlines_probe avg_1 2026-11-20T00:00:00Z
  create deadlines_probe avg_2 2026-11-21T00:00:00Z
  psql_q "update dag_run set state = 'success', start_date = logical_date, end_date = logical_date
           where dag_id = 'deadlines_probe' and run_id in ('avg_1', 'avg_2')" >/dev/null
  create deadlines_probe deadline_1 2026-11-24T00:00:00Z
  for _ in $(seq 1 60); do
    $COMPOSE stop airflow-triggerer >/dev/null 2>&1 || true
    missed=$(psql_q "select count(*) from deadline d join dag_run dr on dr.id = d.dagrun_id
                      where dr.dag_id = 'deadlines_probe' and dr.run_id = 'deadline_1' and d.missed")
    [ "$missed" = "4" ] && break
    sleep 2
  done
  $COMPOSE stop airflow-triggerer >/dev/null 2>&1 || true
  [ "$MODE" != "--rust" ] || assert_stopped airflow-scheduler airflow-triggerer
  pkill -f "airflow-scheduler" 2>/dev/null || true
  $COMPOSE stop airflow-scheduler >/dev/null 2>&1 || true

  printf '### deadlines\n'
  psql_q "select a.name || '|' || d.missed || '|' || coalesce(c.state, '-') || '|' ||
                 (c.data->'__var'->'kwargs'->'__var'->'context'->'__var'->'dag_run'->'__var'->>'dag_run_id') || '|' ||
                 (c.data->'__var'->'kwargs'->'__var'->'context'->'__var'->'dag_run'->'__var'->>'state') || '|' ||
                 ((c.data->'__var'->'kwargs'->'__var'->'context'->'__var'->'deadline'->'__var'->>'id') is not null) || '|' ||
                 coalesce(t.classpath, '-') || '|' || coalesce(t.queue, '-')
          from deadline d
          join dag_run dr on dr.id = d.dagrun_id
          join deadline_alert a on a.id = d.deadline_alert_id
          join callback c on c.id = d.callback_id
          left join trigger t on t.id = c.trigger_id
          where dr.dag_id = 'deadlines_probe' and dr.run_id = 'deadline_1'
          order by a.name"
  printf '### triggers\n'
  psql_q "select a.name || '|' || t.classpath || '|' || coalesce(t.queue, '-') || '|' || (t.kwargs is not null)
          from deadline d
          join dag_run dr on dr.id = d.dagrun_id
          join deadline_alert a on a.id = d.deadline_alert_id
          join callback c on c.id = d.callback_id
          join trigger t on t.id = c.trigger_id
          where dr.dag_id = 'deadlines_probe' and dr.run_id = 'deadline_1'
          order by a.name"
  printf '### trigger-kwargs\n'
  TOKEN=$(psql_q "select t.kwargs from deadline d
                    join dag_run dr on dr.id = d.dagrun_id
                    join deadline_alert a on a.id = d.deadline_alert_id
                    join callback c on c.id = d.callback_id
                    join trigger t on t.id = c.trigger_id
                   where dr.dag_id = 'deadlines_probe' and dr.run_id = 'deadline_1'
                     and a.name = 'queued'")
  set -a; . ./.env; set +a
  AIRFLOW_HOME=/opt/airflow AIRFLOW_CONFIG="$PWD/config/airflow.cfg" \
    AIRFLOW__CORE__FERNET_KEY="$FERNET_KEY" .venv/bin/python - "$TOKEN" <<'PY' 2>/dev/null | grep -E '^(path|kwargs|context|run|run-keys|deadline)='
import json, sys
from airflow.models.crypto import get_fernet
token = sys.argv[1]
data = json.loads(token) if token.startswith("{") else json.loads(get_fernet().decrypt(token.encode()))
context = data.get("callback_kwargs", {}).get("context", {})
dag_run = context.get("dag_run", {})
deadline = context.get("deadline", {})
print("path=" + str(data.get("callback_path")))
print("kwargs=" + ",".join(sorted(data.get("callback_kwargs", {}).keys())))
print("context=" + ",".join(sorted(context.keys())))
print("run=" + str(dag_run.get("dag_run_id")) + "/" + str(dag_run.get("state")))
print("run-keys=" + ",".join(sorted(dag_run.keys())))
def scrub(value):
    if isinstance(value, dict):
        return {k: ("<ts>" if k == "timestamp" else scrub(v)) for k, v in value.items()}
    if isinstance(value, list):
        return [scrub(v) for v in value]
    return value
print("deadline=" + str(deadline.get("id") is not None) + "/" + json.dumps(scrub(deadline.get("deadline_time")), sort_keys=True))
PY
} > /tmp/deadlines-scheduler-out.txt
cat /tmp/deadlines-scheduler-out.txt
assert_native
