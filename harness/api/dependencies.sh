#!/usr/bin/env bash
# `GET .../taskInstances/{task}/dependencies`: the scheduler-queued dependency set (state, run
# state, paused DAG, pool, dates, concurrency, teams, regions), the tuple-shaped 404, and the
# absent serialized/task shapes.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
BASE="http://localhost:8080"
FALLBACK_LOG=/tmp/dependencies-fallback.log
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/dependencies-front.log 2>&1 &)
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
  psql_q "update slot_pool set slots=128, team_name=null where pool='default_pool';
          delete from team where name='dep_team';
          update dag set is_paused=false where dag_id='canary'" >/dev/null 2>&1 || true
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
psql_q "update dag set is_paused=false where dag_id='canary'" >/dev/null
REST="$(cat .dev-token)"
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"deps_1","logical_date":"2026-11-19T00:00:00Z"}' \
  "$BASE/api/v2/dags/canary/dagRuns"
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from task_instance where run_id='deps_1' and task_id='bash' and state='success'")" = "1" ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from task_instance where run_id='deps_1' and task_id='bash' and state='success'")" = "1" ] || {
  echo "the canary task did not finish" >&2; exit 1; }
# The scheduler must not schedule the TI whose dependencies are being read.
$COMPOSE stop airflow-scheduler >/dev/null
psql_q "update dag_run set state='running' where dag_id='canary' and run_id='deps_1'" >/dev/null

TI='/api/v2/dags/canary/dagRuns/deps_1/taskInstances/bash'
state() { psql_q "update task_instance set state=$1 where dag_id='canary' and run_id='deps_1' and task_id='bash'" >/dev/null; }
hit() {
  printf '### %s\n' "$1"
  curl -sS -o /tmp/dependencies-body.json -w 'status=%{http_code}\n' \
    -H "Authorization: Bearer $REST" "$BASE$1"
  sed -E 's/the current date is [0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+[+-][0-9]{2}:[0-9]{2}/the current date is <now>/g' \
    /tmp/dependencies-body.json
  echo
}

{
  hit "$TI/dependencies"
  state "'scheduled'"
  hit "$TI/dependencies"
  state 'NULL'
  hit "$TI/dependencies"
  state "'scheduled'"

  psql_q "update dag_run set state='success' where dag_id='canary' and run_id='deps_1'" >/dev/null
  hit "$TI/dependencies"
  psql_q "update dag_run set state='running' where dag_id='canary' and run_id='deps_1'" >/dev/null

  psql_q "update dag set is_paused=true where dag_id='canary'" >/dev/null
  hit "$TI/dependencies"
  psql_q "update dag set is_paused=false where dag_id='canary'" >/dev/null

  psql_q "update task_instance set pool='nope' where dag_id='canary' and run_id='deps_1' and task_id='bash'" >/dev/null
  hit "$TI/dependencies"
  psql_q "update task_instance set pool='default_pool' where dag_id='canary' and run_id='deps_1' and task_id='bash'" >/dev/null

  psql_q "update slot_pool set slots=0 where pool='default_pool'" >/dev/null
  hit "$TI/dependencies"
  psql_q "update slot_pool set slots=128 where pool='default_pool'" >/dev/null

  psql_q "update dag_run set logical_date='2025-06-01T00:00:00Z' where dag_id='canary' and run_id='deps_1'" >/dev/null
  hit "$TI/dependencies"
  # 2027 is in the future: the reference reason includes its own clock.
  psql_q "update dag_run set logical_date='2027-06-01T00:00:00Z' where dag_id='canary' and run_id='deps_1'" >/dev/null
  hit "$TI/dependencies"
  psql_q "update dag_run set logical_date='2026-11-19T00:00:00Z' where dag_id='canary' and run_id='deps_1'" >/dev/null

  TARGET_SERIALIZED=$(psql_q "select s.id from serialized_dag s
                                join dag_version v on v.id = s.dag_version_id
                               where v.dag_id = 'canary'
                               order by v.version_number desc limit 1")
  BASE_VERSION_ID=$(psql_q "select dag_version_id from serialized_dag where id = '$TARGET_SERIALIZED'")
  psql_q "drop table if exists deps_backup;
          create table deps_backup as select * from serialized_dag where id = '$TARGET_SERIALIZED'" >/dev/null
  # The reference api-server caches decoded Dags by version id: give each mutation
  # a fresh dag_version + serialized_dag pair so both servers decode the edited payload.
  mutate_version() {
    local version_id="$1" serialized_id="$2" data_expr="$3"
    psql_q "insert into dag_version (id, version_number, dag_id, bundle_name, bundle_version, version_data, created_at, last_updated)
            select '$version_id', (select max(version_number) + 1 from dag_version where dag_id = 'canary'),
                   dag_id, bundle_name, bundle_version, version_data, now(), now()
              from dag_version where id = '$BASE_VERSION_ID';
            insert into serialized_dag (id, dag_id, data, data_compressed, created_at, last_updated, dag_hash, dag_version_id)
            select '$serialized_id', dag_id, data, data_compressed, now(), now(), dag_hash, '$version_id'
              from deps_backup;
            update serialized_dag set data = $data_expr where id = '$serialized_id';
            update task_instance set dag_version_id = '$version_id'
             where dag_id = 'canary' and run_id = 'deps_1' and task_id = 'bash'" >/dev/null
  }
  mutate_version '44444444-4444-7444-8444-444444444441' '55555555-5555-7555-8555-555555555551' \
    "jsonb_set(data, '{dag,end_date}', '1767225600.0')"
  hit "$TI/dependencies"
  mutate_version '44444444-4444-7444-8444-444444444442' '55555555-5555-7555-8555-555555555552' \
    "jsonb_set(data, '{dag,tasks}', (select jsonb_agg(case when t->'__var'->>'task_id' = 'bash' then jsonb_set(jsonb_set(t, '{__var,end_date}', '1767225600.0'), '{__var,max_active_tis_per_dag}', '0') else t end) from jsonb_array_elements(data->'dag'->'tasks') t))"
  hit "$TI/dependencies"
  mutate_version '44444444-4444-7444-8444-444444444443' '55555555-5555-7555-8555-555555555553' \
    "jsonb_set(data, '{dag,tasks}', (select jsonb_agg(case when t->'__var'->>'task_id' = 'bash' then jsonb_set(t, '{__var,max_active_tis_per_dagrun}', '0') else t end) from jsonb_array_elements(data->'dag'->'tasks') t))"
  hit "$TI/dependencies"
  mutate_version '44444444-4444-7444-8444-444444444444' '55555555-5555-7555-8555-555555555554' \
    "jsonb_set(data, '{dag,tasks}', (select jsonb_agg(t) from jsonb_array_elements(data->'dag'->'tasks') t where t->'__var'->>'task_id' <> 'bash'))"
  hit "$TI/dependencies"
  psql_q "update task_instance set dag_version_id = '$BASE_VERSION_ID'
           where dag_id = 'canary' and run_id = 'deps_1' and task_id = 'bash';
          delete from serialized_dag where id in ('55555555-5555-7555-8555-555555555551','55555555-5555-7555-8555-555555555552','55555555-5555-7555-8555-555555555553','55555555-5555-7555-8555-555555555554');
          delete from dag_version where id in ('44444444-4444-7444-8444-444444444441','44444444-4444-7444-8444-444444444442','44444444-4444-7444-8444-444444444443','44444444-4444-7444-4444-444444444444')" >/dev/null
  psql_q "delete from serialized_dag where id = '$TARGET_SERIALIZED'" >/dev/null
  hit "$TI/dependencies"
  psql_q "insert into serialized_dag select * from deps_backup" >/dev/null

  psql_q "insert into team(name) values ('dep_team') on conflict do nothing;
          update slot_pool set team_name='dep_team' where pool='default_pool'" >/dev/null
  hit "$TI/dependencies"
  psql_q "update slot_pool set team_name=null where pool='default_pool';
          delete from team where name='dep_team'" >/dev/null

  REGION='33333333-3333-4333-8333-333333333333'
  psql_q "update task_instance set region_id='$REGION', region_index=2
           where dag_id='canary' and run_id='deps_1' and task_id='bash'" >/dev/null
  hit "$TI/dependencies?region_id=$REGION&region_index=2"
  hit '/api/v2/dags/canary/dagRuns/deps_1/taskInstances/bash/2/dependencies?region_id=33333333-3333-4333-8333-333333333333&region_index=2'
  psql_q "update task_instance set region_id='00000000-0000-0000-0000-000000000000', region_index=-1
           where dag_id='canary' and run_id='deps_1' and task_id='bash'" >/dev/null

  hit '/api/v2/dags/canary/dagRuns/deps_1/taskInstances/nope/dependencies'
  hit '/api/v2/dags/canary/dagRuns/deps_1/taskInstances/bash/0/dependencies'
  hit '/api/v2/dags/canary/dagRuns/deps_1/taskInstances/bash/dependencies?region_index=0'
  hit '/api/v2/dags/canary/dagRuns/deps_1/taskInstances/bash/dependencies?map_index=0'
  state "'success'"
} > /tmp/dependencies-out.txt
if [ "$MODE" = "--rust" ] && [ -s "$FALLBACK_LOG" ] &&
   grep -E '/dependencies' "$FALLBACK_LOG" >/dev/null; then
  echo "the dependencies route fell back to the original:" >&2
  cat "$FALLBACK_LOG" >&2
  exit 1
fi
cat /tmp/dependencies-out.txt
