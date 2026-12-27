#!/usr/bin/env bash
# The run deadlines: a new DagRun gets a `deadline` row per DagRun reference (QueuedAt, LogicalDate,
# Fixed, AverageRuntime) and the matching triggerer/executor `callback` row; a Dag without a deadline
# gets none. The scheduler is stopped so the rows stay put.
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
fi
cleanup() {
  kill_own target/debug/run-original-stack
  rm -f dags/deadlines_probe.py
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
rm -f dags/deadlines_probe.py
REST="$(cat .dev-token)"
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
for _ in $(seq 1 60); do
  [ "$(psql_q "select count(*) from dag where dag_id = 'variable_deadline_probe'")" = "1" ] && break
  sleep 5
done
[ "$(psql_q "select count(*) from dag where dag_id = 'variable_deadline_probe'")" = "1" ] || {
  echo "variable_deadline_probe was not parsed" >&2
  exit 1
}
$COMPOSE stop airflow-scheduler >/dev/null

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
  psql_q "update dag_run
             set state = 'success', start_date = logical_date,
                 end_date = logical_date + interval '100 seconds'
           where dag_id = 'deadlines_probe' and run_id in ('avg_1', 'avg_2')" >/dev/null
  create deadlines_probe deadline_1 2026-11-24T00:00:00Z
  create canary plain_1 2026-11-24T00:00:00Z
  for variable in '{"key":"deadline_seconds","value":"42"}' \
                  '{"key":"bad_seconds","value":"abc"}'
  do
    curl -sS -o /dev/null -w "variable=%{http_code}\n" -X POST \
      -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
      -d "$variable" "$BASE/api/v2/variables"
  done
  create variable_deadline_probe variable_1 2026-11-24T00:00:00Z

  printf '### deadlines\n'
  psql_q "select a.name || '|' ||
                 case when a.name in ('queued', 'average')
                      then 'delta=' || round(extract(epoch from d.deadline_time - dr.queued_at))::bigint::text
                      else 'at=' || to_char(d.deadline_time at time zone 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"')
                 end || '|' ||
                 d.missed || '|' || a.reference::text || '|' || a.interval::text
          from deadline d
          join dag_run dr on dr.id = d.dagrun_id
          join deadline_alert a on a.id = d.deadline_alert_id
          where dr.dag_id = 'deadlines_probe' and dr.run_id = 'deadline_1'
          order by a.name"
  printf '### callbacks\n'
  psql_q "select a.name || '|' || c.type || '|' || c.fetch_method || '|' || coalesce(c.state, '-') || '|' ||
                 c.priority_weight || '|' || coalesce(c.bundle_name, '-') || '|' || c.data::text
          from callback c
          join deadline d on d.callback_id = c.id
          join dag_run dr on dr.id = d.dagrun_id
          join deadline_alert a on a.id = d.deadline_alert_id
          where dr.dag_id = 'deadlines_probe' and dr.run_id = 'deadline_1'
          order by a.name"
  printf '### variable-deadlines\n'
  psql_q "select a.name || '|' ||
                 round(extract(epoch from d.deadline_time - dr.queued_at))::bigint || '|' || d.missed
          from deadline d
          join dag_run dr on dr.id = d.dagrun_id
          join deadline_alert a on a.id = d.deadline_alert_id
          where dr.dag_id = 'variable_deadline_probe' and dr.run_id = 'variable_1'
          order by a.name"
  printf '### variable-alerts\n'
  psql_q "select a.name || '|' || a.interval::text
          from deadline_alert a
          join serialized_dag s on s.id = a.serialized_dag_id
          where s.dag_id = 'variable_deadline_probe' order by a.name"
  printf '### variables\n'
  psql_q "select key || '|' || is_encrypted from variable order by key"
  printf '### plain\n'
  psql_q "select (select count(*) from deadline d join dag_run dr on dr.id = d.dagrun_id
                   where dr.dag_id = 'canary' and dr.run_id = 'plain_1') || '|' ||
                 (select count(*) from callback c where c.data->>'dag_id' = 'canary')"
} > /tmp/deadlines-out.txt
cat /tmp/deadlines-out.txt
assert_native
