#!/usr/bin/env bash
# `POST .../dagRuns/{run}/clear`: dry-run lists (only_*), real clears (flags, note,
# run_on_latest_version, mapped expansion), only_new with no created version, mapped-task
# partial/client-default fields, executor_config preservation/proxy, queued_at deadlines,
# trace carriers, the missing-run 404, body 422s and the audit rows.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
BASE="http://localhost:8080"
FALLBACK_LOG="/tmp/clear-run-fallback.log"
CFG_BACKUP="$(mktemp /tmp/clear-run-cfg.XXXXXX)"
cp config/airflow.cfg "$CFG_BACKUP"
restore_config() {
  cp "$CFG_BACKUP" config/airflow.cfg
  rm -f "$CFG_BACKUP"
}

# client_defaults.tasks comes from the dag-processor config at parse time.
.venv/bin/python - <<'PY'
from pathlib import Path
p = Path("config/airflow.cfg")
lines = p.read_text().splitlines(keepends=True)
for i, line in enumerate(lines):
    if line.startswith("default_task_retries"):
        lines[i] = "default_task_retries = 4\n"
        break
p.write_text("".join(lines))
PY

if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/clear-run-front.log 2>&1 &)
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
  rm -f dags/clear_probe.py dags/clear_edge_probe.py dags/clear_exec_probe.py \
        dags/clear_map_probe.py
  restore_config
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
}
trap cleanup EXIT

rm -f dags/clear_probe.py dags/clear_edge_probe.py dags/clear_exec_probe.py dags/clear_map_probe.py
cp harness/api/fixtures/clear_probe_v1.py dags/clear_probe.py
cp harness/api/fixtures/clear_edge_probe.py dags/clear_edge_probe.py
cp harness/api/fixtures/clear_exec_probe_v1.py dags/clear_exec_probe.py
cp harness/api/fixtures/clear_map_probe_v1.py dags/clear_map_probe.py
touch dags/clear_probe.py dags/clear_edge_probe.py dags/clear_exec_probe.py dags/clear_map_probe.py
sh scripts/db-reset.sh >/dev/null
REST="$(cat .dev-token)"

wait_version() {
  local dag="$1" expected="$2"
  for _ in $(seq 1 90); do
    [ "$(psql_q "select count(*) from dag_version where dag_id='$dag'")" -ge "$expected" ] && return 0
    sleep 2
  done
  echo "$dag v$expected was not parsed" >&2; exit 1
}
bump() {
  local dag="$1" file="$2" expected="$3"
  cp "$file" "dags/$dag.py"
  touch "dags/$dag.py"
  $COMPOSE restart airflow-dag-processor >/dev/null 2>&1
  wait_version "$dag" "$expected"
}
for dag in clear_probe clear_edge_probe clear_exec_probe clear_map_probe; do
  wait_version "$dag" 1
done
V1_ID="$(psql_q "select id from dag_version where dag_id='clear_probe' and version_number=1")"
psql_q "set session_replication_role = replica;
         update serialized_dag set dag_version_id='00000000-0000-0000-0000-000000000001'::uuid
          where dag_version_id='$V1_ID';
         update dag_version set id='00000000-0000-0000-0000-000000000001'::uuid where id='$V1_ID'" >/dev/null

create() {
  curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$1\",\"logical_date\":\"$2\"}" \
    "http://localhost:8080/api/v2/dags/$3/dagRuns"
}
prep_run() {
  local dag="$1" run="$2" logical="$3"
  create "$run" "$logical" "$dag"
  psql_q "update dag_run set state='success', run_after='2026-11-19T00:00:00.000001Z',
                 start_date='2026-11-19T00:00:00Z', end_date='2026-11-19T00:00:03Z'
           where dag_id='$dag' and run_id='$run'" >/dev/null
  psql_q "update task_instance set state='success', try_number=1, retry_reason=null, retry_at=null,
                 start_date='2026-11-19T00:00:01Z', end_date='2026-11-19T00:00:02Z', duration=1.0,
                 queued_dttm='2026-11-19T00:00:00.5Z', scheduled_dttm='2026-11-19T00:00:00.4Z',
                 pid=123, hostname='worker-host', unixname='default'
           where dag_id='$dag' and run_id='$run' and working_set" >/dev/null
}

create clear_1 2026-11-19T00:00:00Z canary
create clear_2 2026-11-20T00:00:00Z canary
create clear_3 2026-11-21T00:00:00Z canary
create clear_restart 2026-11-22T00:00:00Z canary
create clear_parent 2026-11-23T00:00:00Z canary
psql_q "update dag_run set conf='{\"airflow/task_span_detail_level\":2,\"airflow/trace_sampled\":true}'::jsonb
         where dag_id='canary' and run_id='clear_1'" >/dev/null
psql_q "update dag_run set conf='{\"airflow/dagrun_parent_trace_context\":{\"traceparent\":\"00-11111111111111111111111111111111-2222222222222222-01\",\"tracestate\":\"foo=bar\"}}'::jsonb
         where dag_id='canary' and run_id='clear_parent'" >/dev/null
psql_q "update dag set is_paused=false where dag_id='example_task_state_store_mapped'" >/dev/null
create mapped_clear 2026-11-19T00:00:00Z example_task_state_store_mapped
for _ in $(seq 1 120); do
  [ "$(psql_q "select count(*) from task_instance where dag_id='example_task_state_store_mapped' and run_id='mapped_clear' and task_id='process_table' and state='success'")" -ge 3 ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from task_instance where dag_id='example_task_state_store_mapped' and run_id='mapped_clear' and task_id='process_table' and state='success'")" -ge 3 ] || {
  echo "the mapped run did not expand" >&2; exit 1; }
$COMPOSE stop airflow-scheduler >/dev/null
psql_q "update dag_run set state='success', run_after='2026-11-19T00:00:00.000001Z'
         where run_id in ('clear_1','clear_3')" >/dev/null
psql_q "update dag_run set state='failed', run_after='2026-11-20T00:00:00.000001Z' where run_id='clear_2'" >/dev/null
psql_q "update dag_run set state='running', start_date='2026-11-19T00:00:00Z', end_date=null
         where run_id='clear_restart'" >/dev/null
psql_q "update dag_run set state='success', start_date='2026-11-19T00:00:00Z', end_date='2026-11-19T00:00:03Z'
         where run_id='clear_parent'" >/dev/null
psql_q "delete from task_instance where run_id like 'clear_%' and task_id='flaky' and working_set is not true" >/dev/null
psql_q "update task_instance set state='success', try_number=1, retry_reason=null, retry_at=null
         where run_id like 'clear_%' and working_set and task_id in ('bash','consume','produce','flaky')" >/dev/null
psql_q "update task_instance set state=null, try_number=0
         where run_id like 'clear_%' and working_set and task_id='deferrable'" >/dev/null
psql_q "update task_instance set state='running'
         where run_id='clear_restart' and working_set and task_id='bash'" >/dev/null
psql_q "update task_instance set state='failed'
         where run_id='clear_parent' and working_set and task_id='bash'" >/dev/null
psql_q "delete from rtif_v2 where task_instance_id in (
           select id from task_instance where run_id like 'clear_%' and task_id='flaky' and working_set)" >/dev/null
psql_q "update task_instance set start_date='2026-11-19T00:00:01Z', end_date='2026-11-19T00:00:02Z',
               duration=1.0, queued_dttm='2026-11-19T00:00:00.5Z',
               scheduled_dttm='2026-11-19T00:00:00.4Z', pid=123, hostname='worker-host',
               unixname='default'
         where run_id like 'clear_%'" >/dev/null
psql_q "update dag_version set created_at='2026-11-19T00:00:00Z' where dag_id='canary'" >/dev/null

# Deterministic mapped-run rows: one mapped expansion row fails, the rest succeeded.
psql_q "update dag_run set state='success', run_after='2026-11-19T00:00:00.000001Z',
               start_date='2026-11-19T00:00:00Z', end_date='2026-11-19T00:00:03Z'
         where dag_id='example_task_state_store_mapped' and run_id='mapped_clear'" >/dev/null
psql_q "update task_instance set state='success', try_number=1, retry_reason=null, retry_at=null,
               start_date='2026-11-19T00:00:01Z', end_date='2026-11-19T00:00:02Z', duration=1.0,
               queued_dttm='2026-11-19T00:00:00.5Z', scheduled_dttm='2026-11-19T00:00:00.4Z',
               pid=123, hostname='worker-host', unixname='default'
         where dag_id='example_task_state_store_mapped' and run_id='mapped_clear' and working_set" >/dev/null
psql_q "update task_instance set state='failed'
         where dag_id='example_task_state_store_mapped' and run_id='mapped_clear'
           and task_id='process_table' and region_index=1 and working_set" >/dev/null
psql_q "update dag_version set created_at='2026-11-19T00:00:00Z' where dag_id='example_task_state_store_mapped'" >/dev/null

# Runs on v1 of clear_probe; probe_null has no created version (only_new must not clear).
create probe_1 2026-11-19T00:00:00Z clear_probe
create probe_2 2026-11-20T00:00:00Z clear_probe
create probe_null 2026-11-21T00:00:00Z clear_probe
psql_q "update dag_run set state='success', start_date='2026-11-19T00:00:00Z', end_date='2026-11-19T00:00:03Z'
         where dag_id='clear_probe'" >/dev/null
psql_q "update dag_run set created_dag_version_id=null, bundle_version=null
         where dag_id='clear_probe' and run_id='probe_null'" >/dev/null
psql_q "update task_instance set state='success', try_number=1,
               start_date='2026-11-19T00:00:01Z', end_date='2026-11-19T00:00:02Z', duration=1.0,
               hostname='worker-host', unixname='default'
         where dag_id='clear_probe' and working_set" >/dev/null

# Mapped-task settings (partial_kwargs + client_defaults retries), executor_config and map versions.
prep_run clear_edge_probe edge_same 2026-11-19T00:00:00Z
prep_run clear_exec_probe exec_same 2026-11-19T00:00:00Z
prep_run clear_exec_probe exec_new 2026-11-20T00:00:00Z
prep_run clear_map_probe map_more 2026-11-19T00:00:00Z

# DagRun queued_at deadline: good alert recalculates on clear; malformed interval stays unchanged.
create deadline_clear 2026-11-19T00:00:00Z example_deadline_alert
RUN_PK="$(psql_q "select id from dag_run where dag_id='example_deadline_alert' and run_id='deadline_clear'")"
GOOD_ALERT="$(psql_q "select deadline_alert_id from deadline where dagrun_id=$RUN_PK limit 1")"
psql_q "update deadline set deadline_time='2020-01-01T00:00:00Z' where dagrun_id=$RUN_PK" >/dev/null
psql_q "insert into deadline_alert (id, created_at, serialized_dag_id, name, description, reference, interval, callback_def)
        select '00000000-0000-4000-8000-0000000000b1'::uuid, now(), serialized_dag_id, 'bad_interval', description,
               reference, '\"bad\"'::json, callback_def
          from deadline_alert where id='$GOOD_ALERT'" >/dev/null
psql_q "insert into deadline (id, created_at, last_updated_at, dagrun_id, deadline_time, missed, callback_id, deadline_alert_id)
        select '00000000-0000-4000-8000-0000000000b2'::uuid, now(), now(), $RUN_PK,
               '2020-01-01T00:00:00Z', false, callback_id, '00000000-0000-4000-8000-0000000000b1'::uuid
          from deadline where dagrun_id=$RUN_PK limit 1" >/dev/null

call() {
  local label="$1" run="$2" body="$3"
  printf '### %s %s\n' "$run" "$label"
  curl -sS -o /tmp/clear-run-body.json -w 'status=%{http_code}\n' -X POST \
    -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' -d "$body" \
    "$BASE/api/v2/dags/canary/dagRuns/$run/clear"
  # The dry-run query has no ORDER BY (`services/public/dag_run.py:128-145`): sort its rows so the
  # comparison does not depend on the plan.
  .venv/bin/python - <<'PY'
import json
p = "/tmp/clear-run-body.json"
data = json.load(open(p))
items = data.get("task_instances") if isinstance(data, dict) else None
if isinstance(items, list):
    items.sort(key=lambda ti: (ti["task_id"], ti.get("map_index", -1)))
    open(p, "w").write(json.dumps(data, ensure_ascii=False, separators=(",", ":")))
PY
  sed -E 's/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/<uuid>/g;
          s/[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z/<t>/g' /tmp/clear-run-body.json
  echo
}
call_dag() {
  local label="$1" dag="$2" run="$3" body="$4"
  printf '### %s %s %s\n' "$dag" "$run" "$label"
  curl -sS -o /tmp/clear-run-body.json -w 'status=%{http_code}\n' -X POST \
    -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' -d "$body" \
    "$BASE/api/v2/dags/$dag/dagRuns/$run/clear"
  .venv/bin/python - <<'PY'
import json
p = "/tmp/clear-run-body.json"
data = json.load(open(p))
items = data.get("task_instances") if isinstance(data, dict) else None
if isinstance(items, list):
    items.sort(key=lambda ti: (ti["task_id"], ti.get("map_index", -1)))
    open(p, "w").write(json.dumps(data, ensure_ascii=False, separators=(",", ":")))
PY
  sed -E 's/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/<uuid>/g;
          s/[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z/<t>/g' /tmp/clear-run-body.json
  echo
}

{
  call dry-run clear_1 '{"dry_run":true}'
  call full clear_1 '{"dry_run":false,"note":"resumed"}'
  printf '### runs\n'
  psql_q "select dr.run_id || '|' || coalesce(dr.state, '-') || '|' || dr.clear_number || '|' ||
                 case when dr.start_date is null then '-' else 'start' end || '|' ||
                 case when dr.end_date is null then '-' else 'end' end || '|' ||
                 case when dr.queued_at is null then '-' else 'queued' end || '|' ||
                 coalesce(dr.bundle_version, '-') || '|' || coalesce(n.content, '-') || '|' ||
                 coalesce(dr.partition_key, '-') || '|' ||
                 case when dr.partition_date is null then '-' else 'pdate' end
            from dag_run dr left join dag_run_note n on n.dag_run_id = dr.id
           where dr.run_id like 'clear_%' order by dr.run_id"
  printf '### tis\n'
  psql_q "select run_id || '|' || task_id || '|' || region_index || '|' ||
                 case when region_id = '00000000-0000-0000-0000-000000000000'::uuid then 'S' else 'R' end || '|' ||
                 try_number || '|' || coalesce(state, '-') || '|' || coalesce(working_set::text, '-') || '|' ||
                 coalesce(archived_reason, '-') || '|' || max_tries
            from task_instance where run_id like 'clear_%'
           order by run_id, task_id, region_index, try_number"
  call only-failed clear_2 '{"dry_run":false,"only_failed":true}'
  call parent-only-failed clear_parent '{"dry_run":false,"only_failed":true}'
  call full-restart clear_restart '{"dry_run":false}'
  call only-new clear_1 '{"dry_run":false,"only_new":true}'
  call missing nope '{"dry_run":false}'
  call invalid clear_3 '{"dry_run":false,"only_new":true,"only_failed":true}'
  call note-too-long clear_3 "{\"dry_run\":false,\"note\":\"$(printf 'a%.0s' $(seq 1 1001))\"}"
  call extra-key clear_3 '{"dry_run":false,"zzz":1}'
  call bad-type clear_3 '{"dry_run":null}'
  call bad-date clear_3 '{"dry_run":"maybe"}'
  call no-note clear_3 '{"dry_run":false}'

  call_dag mapped-dry example_task_state_store_mapped mapped_clear '{"dry_run":true}'
  call_dag mapped-only-failed-dry example_task_state_store_mapped mapped_clear '{"dry_run":true,"only_failed":true}'
  call_dag mapped-only-failed-real example_task_state_store_mapped mapped_clear '{"dry_run":false,"only_failed":true}'
  call_dag mapped-full-real example_task_state_store_mapped mapped_clear '{"dry_run":false,"note":"mapped"}'

  # Native same-version clears: mapped partial/default fields and stored executor_config bytes.
  call_dag edge-same clear_edge_probe edge_same '{"dry_run":false,"note":"edge"}'
  call_dag exec-same clear_exec_probe exec_same '{"dry_run":false,"note":"exec"}'
  call_dag deadline-clear example_deadline_alert deadline_clear '{"dry_run":false}'

  call_dag probe-only-new-dry clear_probe probe_1 '{"dry_run":true,"only_new":true}'
  call_dag probe-only-new-real clear_probe probe_1 '{"dry_run":false,"only_new":true,"note":"new only"}'
  call_dag probe-null-only-new clear_probe probe_null '{"dry_run":false,"only_new":true}'
  call_dag probe-run-latest clear_probe probe_2 '{"dry_run":false,"run_on_latest_version":true,"note":"latest"}'

  if [ "$MODE" = "--rust" ] && [ -s "$FALLBACK_LOG" ]; then
    echo "native clear shape fell back to the original:" >&2
    cat "$FALLBACK_LOG" >&2
    exit 1
  fi

  printf '### runs-after\n'
  psql_q "select dr.dag_id || '|' || dr.run_id || '|' || coalesce(dr.state, '-') || '|' || dr.clear_number || '|' ||
                 coalesce(dr.created_dag_version_id::text, '-') || '|' ||
                 case when dr.start_date is null then '-' else 'start' end || '|' ||
                 case when dr.end_date is null then '-' else 'end' end || '|' ||
                 case when dr.queued_at is null then '-' else 'queued' end || '|' || coalesce(n.content, '-')
            from dag_run dr left join dag_run_note n on n.dag_run_id = dr.id
           where dr.dag_id in ('canary','example_task_state_store_mapped','clear_probe',
                               'clear_edge_probe','clear_exec_probe')
           order by dr.dag_id, dr.run_id" | sed -E 's/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/<uuid>/g'
  printf '### mapped-tis\n'
  psql_q "select dag_id || '|' || run_id || '|' || task_id || '|' || region_index || '|' ||
                 case when region_id = '00000000-0000-0000-0000-000000000000'::uuid then 'S' else 'R' end || '|' ||
                 try_number || '|' || coalesce(state, '-') || '|' || coalesce(working_set::text, '-') || '|' ||
                 coalesce(archived_reason, '-') || '|' || max_tries || '|' || pool || '|' ||
                 coalesce(pool_slots::text, '-') || '|' || queue || '|' || coalesce(priority_weight::text, '-') || '|' ||
                 coalesce(executor, '-') || '|' ||
                 case when executor_config = decode('80057d942e', 'hex') then 'empty'
                      when executor_config is null then 'null'
                      else encode(executor_config, 'hex') end || '|' ||
                 coalesce(dag_version_id::text, '-') || '|' ||
                 coalesce(operator, '-') || '|' || coalesce(custom_operator_name, '-')
            from task_instance
           where dag_id in ('example_task_state_store_mapped','clear_probe','clear_edge_probe',
                            'clear_exec_probe','clear_map_probe')
           order by dag_id, run_id, task_id, region_index, try_number" |
    sed -E 's/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/<uuid>/g'
  printf '### carriers\n'
  psql_q "select dr.run_id || '|' ||
                 right(dr.context_carrier#>>'{__var,traceparent}', 2) || '|' ||
                 coalesce(dr.context_carrier#>>'{__var,tracestate}', '-') || '|' ||
                 (dr.context_carrier#>>'{__var,traceparent}' ~ '^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$')::text || '|' ||
                 case when dr.run_id = 'clear_parent'
                      then (dr.context_carrier#>>'{__var,traceparent}' like '00-11111111111111111111111111111111-%')::text
                      else '-' end || '|' ||
                 case when dr.run_id = 'clear_parent'
                      then coalesce((select bool_and(ti.context_carrier = dr.context_carrier)
                                       from task_instance ti
                                      where ti.dag_id = dr.dag_id and ti.run_id = dr.run_id
                                        and ti.working_set and ti.task_id = 'bash'), false)::text
                      else coalesce((select bool_and(ti.context_carrier = dr.context_carrier)
                                       from task_instance ti
                                      where ti.dag_id = dr.dag_id and ti.run_id = dr.run_id
                                        and ti.working_set), false)::text
                 end
            from dag_run dr
           where dr.dag_id = 'canary' and dr.run_id in ('clear_1','clear_parent','clear_restart')
           order by dr.run_id"
  printf '### deadlines\n'
  psql_q "select coalesce(da.name, '-') || '|' ||
                 case when d.deadline_time = '2020-01-01T00:00:00Z'::timestamptz then 'unchanged'
                      else 'recalculated|' || round(extract(epoch from (d.deadline_time - dr.queued_at)))::int::text end
            from deadline d
            join dag_run dr on dr.id = d.dagrun_id
            join deadline_alert da on da.id = d.deadline_alert_id
           where dr.run_id = 'deadline_clear' order by da.name nulls first"
  printf '### audit\n'
  psql_q "select event || '|' || coalesce(dag_id, '-') || '|' || coalesce(run_id, '-') || '|' ||
                 coalesce(owner, '-') || '|' || extra
            from log where event = 'clear_dag_run' order by id"

  # Documented proxy shapes: version changes on mapped Dags and tasks with executor_config.
  bump clear_probe harness/api/fixtures/clear_probe_v2.py 2
  V2_ID="$(psql_q "select id from dag_version where dag_id='clear_probe' and version_number=2")"
  psql_q "set session_replication_role = replica;
           update serialized_dag set dag_version_id='00000000-0000-0000-0000-000000000002'::uuid
            where dag_version_id='$V2_ID';
           update dag_version set id='00000000-0000-0000-0000-000000000002'::uuid where id='$V2_ID'" >/dev/null
  bump clear_exec_probe harness/api/fixtures/clear_exec_probe_v2.py 2
  bump clear_map_probe harness/api/fixtures/clear_map_probe_v2.py 2

  call_dag exec-new clear_exec_probe exec_new '{"dry_run":false,"run_on_latest_version":true}'
  call_dag map-more clear_map_probe map_more '{"dry_run":false,"run_on_latest_version":true}'

  prep_run clear_map_probe map_fewer 2026-11-20T00:00:00Z
  bump clear_map_probe harness/api/fixtures/clear_map_probe_v3.py 3
  call_dag map-fewer clear_map_probe map_fewer '{"dry_run":false,"run_on_latest_version":true}'

  prep_run clear_map_probe map_m2p 2026-11-21T00:00:00Z
  bump clear_map_probe harness/api/fixtures/clear_map_probe_v4.py 4
  call_dag map-m2p clear_map_probe map_m2p '{"dry_run":false,"run_on_latest_version":true}'

  prep_run clear_map_probe map_p2m 2026-11-22T00:00:00Z
  bump clear_map_probe harness/api/fixtures/clear_map_probe_v5.py 5
  call_dag map-p2m clear_map_probe map_p2m '{"dry_run":false,"run_on_latest_version":true}'

  if [ "$MODE" = "--rust" ] && [ ! -s "$FALLBACK_LOG" ]; then
    echo "mapped/executor version-change shapes did not proxy" >&2
    exit 1
  fi

  printf '### proxy-runs\n'
  psql_q "select dr.dag_id || '|' || dr.run_id || '|' || coalesce(dr.state, '-') || '|' || dr.clear_number || '|' ||
                 coalesce(dr.created_dag_version_id::text, '-') || '|' ||
                 case when dr.start_date is null then '-' else 'start' end || '|' ||
                 case when dr.end_date is null then '-' else 'end' end || '|' ||
                 case when dr.queued_at is null then '-' else 'queued' end
            from dag_run dr
           where dr.dag_id in ('clear_exec_probe','clear_map_probe')
           order by dr.dag_id, dr.run_id" |
    sed -E 's/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/<uuid>/g'
  printf '### proxy-tis\n'
  psql_q "select dag_id || '|' || run_id || '|' || task_id || '|' || region_index || '|' ||
                 try_number || '|' || coalesce(state, '-') || '|' || coalesce(working_set::text, '-') || '|' ||
                 coalesce(archived_reason, '-') || '|' || coalesce(max_tries::text, '-') || '|' || pool || '|' ||
                 coalesce(pool_slots::text, '-') || '|' || queue || '|' || coalesce(priority_weight::text, '-') || '|' ||
                 coalesce(executor, '-') || '|' ||
                 case when executor_config = decode('80057d942e', 'hex') then 'empty'
                      when executor_config is null then 'null'
                      else encode(executor_config, 'hex') end || '|' ||
                 coalesce(dag_version_id::text, '-')
            from task_instance
           where dag_id in ('clear_exec_probe','clear_map_probe')
           order by dag_id, run_id, task_id, region_index, try_number" |
    sed -E 's/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/<uuid>/g'
} > /tmp/clear-run-out.txt
cat /tmp/clear-run-out.txt
