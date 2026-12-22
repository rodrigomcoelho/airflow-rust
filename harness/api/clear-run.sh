#!/usr/bin/env bash
# `POST .../dagRuns/{run}/clear`: dry-run lists (only_*), real clears (flags, note,
# run_on_latest_version, mapped expansion), the missing-run 404, body 422s and the audit rows.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
BASE="http://localhost:8080"
FALLBACK_LOG="/tmp/clear-run-fallback.log"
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
  rm -f dags/clear_probe.py
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
}
trap cleanup EXIT

rm -f dags/clear_probe.py
cp harness/api/fixtures/clear_probe_v1.py dags/clear_probe.py
touch dags/clear_probe.py
sh scripts/db-reset.sh >/dev/null
REST="$(cat .dev-token)"
# Wait for the probe Dag (and example mapped Dag) to be parsed.
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from dag_version where dag_id='clear_probe'")" -ge 1 ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from dag_version where dag_id='clear_probe'")" -ge 1 ] || {
  echo "clear_probe was not parsed" >&2; exit 1; }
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
create clear_1 2026-11-19T00:00:00Z canary
create clear_2 2026-11-20T00:00:00Z canary
create clear_3 2026-11-21T00:00:00Z canary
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
psql_q "delete from task_instance where run_id like 'clear_%' and task_id='flaky' and working_set is not true" >/dev/null
psql_q "update task_instance set state='success', try_number=1, retry_reason=null, retry_at=null
         where run_id like 'clear_%' and working_set and task_id in ('bash','consume','produce','flaky')" >/dev/null
psql_q "update task_instance set state=null, try_number=0
         where run_id like 'clear_%' and working_set and task_id='deferrable'" >/dev/null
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

# Two runs created on v1 of clear_probe; the Dag file is then updated to v2 (new task `second`).
create probe_1 2026-11-19T00:00:00Z clear_probe
create probe_2 2026-11-20T00:00:00Z clear_probe
psql_q "update dag_run set state='success', start_date='2026-11-19T00:00:00Z', end_date='2026-11-19T00:00:03Z'
         where dag_id='clear_probe'" >/dev/null
psql_q "update task_instance set state='success', try_number=1,
               start_date='2026-11-19T00:00:01Z', end_date='2026-11-19T00:00:02Z', duration=1.0,
               hostname='worker-host', unixname='default'
         where dag_id='clear_probe' and working_set" >/dev/null
cp harness/api/fixtures/clear_probe_v2.py dags/clear_probe.py
touch dags/clear_probe.py
$COMPOSE restart airflow-dag-processor >/dev/null 2>&1
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from dag_version where dag_id='clear_probe'")" -ge 2 ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from dag_version where dag_id='clear_probe'")" -ge 2 ] || {
  echo "clear_probe v2 was not parsed" >&2; exit 1; }
# Pin the v2 UUID so dag_versions ordering is identical in both A/B runs.
V2_ID="$(psql_q "select id from dag_version where dag_id='clear_probe' and version_number=2")"
psql_q "set session_replication_role = replica;
         update serialized_dag set dag_version_id='00000000-0000-0000-0000-000000000002'::uuid
          where dag_version_id='$V2_ID';
         update dag_version set id='00000000-0000-0000-0000-000000000002'::uuid where id='$V2_ID'" >/dev/null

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

  call_dag probe-only-new-dry clear_probe probe_1 '{"dry_run":true,"only_new":true}'
  call_dag probe-only-new-real clear_probe probe_1 '{"dry_run":false,"only_new":true,"note":"new only"}'
  call_dag probe-run-latest clear_probe probe_2 '{"dry_run":false,"run_on_latest_version":true,"note":"latest"}'
  printf '### runs-after\n'
  psql_q "select dr.dag_id || '|' || dr.run_id || '|' || coalesce(dr.state, '-') || '|' || dr.clear_number || '|' ||
                 coalesce(dr.created_dag_version_id::text, '-') || '|' ||
                 case when dr.start_date is null then '-' else 'start' end || '|' ||
                 case when dr.end_date is null then '-' else 'end' end || '|' ||
                 case when dr.queued_at is null then '-' else 'queued' end || '|' || coalesce(n.content, '-')
            from dag_run dr left join dag_run_note n on n.dag_run_id = dr.id
           where dr.dag_id in ('canary','example_task_state_store_mapped','clear_probe')
           order by dr.dag_id, dr.run_id" | sed -E 's/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/<uuid>/g'
  printf '### mapped-tis\n'
  psql_q "select run_id || '|' || task_id || '|' || region_index || '|' ||
                 case when region_id = '00000000-0000-0000-0000-000000000000'::uuid then 'S' else 'R' end || '|' ||
                 try_number || '|' || coalesce(state, '-') || '|' || coalesce(working_set::text, '-') || '|' ||
                 coalesce(archived_reason, '-') || '|' || max_tries || '|' || pool || '|' || queue || '|' ||
                 coalesce(operator, '-') || '|' || coalesce(custom_operator_name, '-')
            from task_instance
           where dag_id in ('example_task_state_store_mapped','clear_probe')
           order by dag_id, run_id, task_id, region_index, try_number"
  printf '### audit\n'
  psql_q "select event || '|' || coalesce(dag_id, '-') || '|' || coalesce(run_id, '-') || '|' ||
                 coalesce(owner, '-') || '|' || extra
            from log where event = 'clear_dag_run' order by id"
} > /tmp/clear-run-out.txt
if [ "$MODE" = "--rust" ] && [ -s "$FALLBACK_LOG" ]; then
  echo "clear-run fell back to the original:" >&2
  cat "$FALLBACK_LOG" >&2
  exit 1
fi
cat /tmp/clear-run-out.txt
