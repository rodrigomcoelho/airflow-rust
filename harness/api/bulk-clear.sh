#!/usr/bin/env bash
# `POST /dags/{dag}/clearDagRuns`: the native bulk clear (concrete URL, dedupe, note, wildcard
# entries, flags/dry-run, mapped expansion, partition selectors), the 400/422/404s, the atomic 404,
# the Viewer 403 and the audit rows.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
BASE="http://localhost:8080"
FALLBACK_LOG="/tmp/bulk-clear-fallback.log"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/bulk-clear-front.log 2>&1 &)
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
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
REST="$(cat .dev-token)"
create() {
  curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$1\",\"logical_date\":\"$2\"}" \
    "http://localhost:8080/api/v2/dags/$3/dagRuns"
}
create bulk_1 2026-11-19T00:00:00Z canary
create bulk_2 2026-11-20T00:00:00Z canary
create bulk_3 2026-11-21T00:00:00Z canary
create part_1 2026-12-01T00:00:00Z canary
create part_2 2026-12-02T00:00:00Z canary
create part_3 2026-12-03T00:00:00Z canary
psql_q "update dag set is_paused=false where dag_id='example_task_state_store_mapped'" >/dev/null
create mapped_bulk 2026-11-19T00:00:00Z example_task_state_store_mapped
for _ in $(seq 1 120); do
  [ "$(psql_q "select count(*) from task_instance where dag_id='example_task_state_store_mapped' and run_id='mapped_bulk' and task_id='process_table' and state='success'")" -ge 3 ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from task_instance where dag_id='example_task_state_store_mapped' and run_id='mapped_bulk' and task_id='process_table' and state='success'")" -ge 3 ] || {
  echo "the mapped run did not expand" >&2; exit 1; }
$COMPOSE stop airflow-scheduler >/dev/null
psql_q "update dag_run set state='success', run_after='2026-11-19T00:00:00.000001Z'
         where run_id in ('bulk_1','bulk_2','bulk_3')" >/dev/null
psql_q "delete from task_instance where run_id like 'bulk\_%' and task_id='flaky' and working_set is not true" >/dev/null
psql_q "update task_instance set state='success', try_number=1, retry_reason=null, retry_at=null
         where run_id like 'bulk\_%' and working_set and task_id in ('bash','consume','produce','flaky')" >/dev/null
psql_q "update task_instance set state=null, try_number=0
         where run_id like 'bulk\_%' and working_set and task_id='deferrable'" >/dev/null
psql_q "delete from rtif_v2 where task_instance_id in (
           select id from task_instance where run_id like 'bulk\_%' and task_id='flaky' and working_set)" >/dev/null
psql_q "update task_instance set start_date='2026-11-19T00:00:01Z', end_date='2026-11-19T00:00:02Z',
               duration=1.0, queued_dttm='2026-11-19T00:00:00.5Z',
               scheduled_dttm='2026-11-19T00:00:00.4Z', pid=123, hostname='worker-host',
               unixname='default'
         where run_id like 'bulk\_%'" >/dev/null
psql_q "update dag_version set created_at='2026-11-19T00:00:00Z' where dag_id='canary'" >/dev/null
# Partition fixture runs.
psql_q "update dag_run set state='success', run_after='2026-11-19T00:00:00.000001Z'
         where run_id like 'part\_%'" >/dev/null
psql_q "update task_instance set state='success', try_number=1, retry_reason=null, retry_at=null,
               start_date='2026-11-19T00:00:01Z', end_date='2026-11-19T00:00:02Z', duration=1.0,
               queued_dttm='2026-11-19T00:00:00.5Z', scheduled_dttm='2026-11-19T00:00:00.4Z',
               pid=123, hostname='worker-host', unixname='default'
         where run_id like 'part\_%' and working_set" >/dev/null
psql_q "delete from task_instance where run_id like 'part\_%' and working_set is not true" >/dev/null
psql_q "update dag_run set partition_key='p1', partition_date='2026-12-01T00:00:00Z' where run_id='part_1'" >/dev/null
psql_q "update dag_run set partition_key='p1', partition_date='2026-12-02T00:00:00Z' where run_id='part_2'" >/dev/null
psql_q "update dag_run set partition_key='p3', partition_date='2026-12-03T00:00:00Z' where run_id='part_3'" >/dev/null
# Deterministic mapped-run rows.
psql_q "update dag_run set state='success', run_after='2026-11-19T00:00:00.000001Z',
               start_date='2026-11-19T00:00:00Z', end_date='2026-11-19T00:00:03Z'
         where dag_id='example_task_state_store_mapped' and run_id='mapped_bulk'" >/dev/null
psql_q "update task_instance set state='success', try_number=1, retry_reason=null, retry_at=null,
               start_date='2026-11-19T00:00:01Z', end_date='2026-11-19T00:00:02Z', duration=1.0,
               queued_dttm='2026-11-19T00:00:00.5Z', scheduled_dttm='2026-11-19T00:00:00.4Z',
               pid=123, hostname='worker-host', unixname='default'
         where dag_id='example_task_state_store_mapped' and run_id='mapped_bulk' and working_set" >/dev/null
psql_q "update dag_version set created_at='2026-11-19T00:00:00Z' where dag_id='example_task_state_store_mapped'" >/dev/null

sh scripts/run-original-cli.sh users create --username bulk_viewer --firstname Bulk \
  --lastname Viewer --email bulk@example.com --role Viewer --password bulkpw >/dev/null 2>&1
VIEWER=$(curl -sS -X POST -H 'Content-Type: application/json' \
  -d '{"username":"bulk_viewer","password":"bulkpw"}' "$BASE/auth/token" \
  | .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')

call() {
  local label="$1" url_dag="$2" body="$3" token="${4:-$REST}"
  printf '### %s\n' "$label"
  curl -sS -o /tmp/bulk-clear-body.json -w 'status=%{http_code}\n' -X POST \
    -H "Authorization: Bearer $token" -H 'Content-Type: application/json' -d "$body" \
    "$BASE/api/v2/dags/$url_dag/clearDagRuns"
  # The dry-run query has no ORDER BY (`services/public/dag_run.py:128-145`): sort its rows so the
  # comparison does not depend on the plan.
  .venv/bin/python - <<'PY'
import json
p = "/tmp/bulk-clear-body.json"
data = json.load(open(p))
items = data.get("task_instances") if isinstance(data, dict) else None
if isinstance(items, list):
    items.sort(key=lambda ti: (ti["task_id"], ti.get("map_index", -1)))
    open(p, "w").write(json.dumps(data, ensure_ascii=False, separators=(",", ":")))
PY
  sed -E 's/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/<uuid>/g;
          s/[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z/<t>/g' /tmp/bulk-clear-body.json
  echo
}

{
  call concrete canary \
    '{"dag_runs":[{"dag_run_id":"bulk_1"},{"dag_run_id":"bulk_2"},{"dag_run_id":"bulk_1"}],"dry_run":false,"note":"resumed"}'
  printf '### runs\n'
  psql_q "select dr.run_id || '|' || coalesce(dr.state, '-') || '|' || dr.clear_number || '|' ||
                 coalesce(n.content, '-')
            from dag_run dr left join dag_run_note n on n.dag_run_id = dr.id
           where dr.run_id like 'bulk\_%' order by dr.run_id"
  printf '### tis\n'
  psql_q "select run_id || '|' || task_id || '|' || region_index || '|' || try_number || '|' ||
                 coalesce(state, '-') || '|' || coalesce(working_set::text, '-') || '|' ||
                 coalesce(archived_reason, '-') || '|' || max_tries
            from task_instance where run_id like 'bulk\_%'
           order by run_id, task_id, region_index, try_number"
  call wildcard '~' \
    '{"dag_runs":[{"dag_id":"canary","dag_run_id":"bulk_3"}],"dry_run":false}'
  call mismatch canary \
    '{"dag_runs":[{"dag_id":"other","dag_run_id":"bulk_1"}],"dry_run":false}'
  call wildcard-missing-dag '~' \
    '{"dag_runs":[{"dag_run_id":"bulk_1"}],"dry_run":false}'
  call atomic-404 canary \
    '{"dag_runs":[{"dag_run_id":"bulk_3"},{"dag_run_id":"nope"}],"dry_run":false}'
  printf '### after-404\n'
  psql_q "select run_id || '|' || coalesce(state, '-') || '|' || clear_number
            from dag_run where run_id like 'bulk\_%' order by run_id"
  call dry-run canary \
    '{"dag_runs":[{"dag_run_id":"bulk_1"}],"dry_run":true}'
  call default-dry-run canary \
    '{"dag_runs":[{"dag_run_id":"bulk_1"}]}'
  call only-new canary \
    '{"dag_runs":[{"dag_run_id":"bulk_2"}],"dry_run":false,"only_new":true}'
  call only-new-dry canary \
    '{"dag_runs":[{"dag_run_id":"bulk_2"}],"dry_run":true,"only_new":true}'
  call only-new-failed canary \
    '{"dag_runs":[{"dag_run_id":"bulk_2"}],"only_new":true,"only_failed":true}'
  call empty canary '{"dag_runs":[],"dry_run":false}'
  call both-modes canary \
    '{"dag_runs":[{"dag_run_id":"bulk_2"}],"partition_key":"p1","dry_run":false}'
  call item-extra canary \
    '{"dag_runs":[{"dag_run_id":"bulk_2","extra":1}],"dry_run":false}'
  call item-state-bad canary \
    '{"dag_runs":[{"dag_run_id":"bulk_2","state":"bogus"}],"dry_run":false}'
  call item-state-valid canary \
    '{"dag_runs":[{"dag_run_id":"bulk_2","state":"success","note":"ignored item note"}],"dry_run":true}'
  call note-too-long canary \
    "{\"dag_runs\":[{\"dag_run_id\":\"bulk_2\"}],\"dry_run\":false,\"note\":\"$(printf 'a%.0s' $(seq 1 1001))\"}"
  call malformed canary '{'
  call part-key-dry canary '{"partition_key":"p1"}'
  call part-window-dry canary \
    '{"partition_date_start":"2026-12-02T00:00:00Z","partition_date_end":"2026-12-02T00:00:00Z"}'
  call part-date-order canary \
    '{"partition_date_start":"2026-12-03T00:00:00Z","partition_date_end":"2026-12-02T00:00:00Z","dry_run":false}'
  call part-wildcard '~' '{"partition_key":"p1","dry_run":false}'
  call part-missing-dag nope '{"partition_key":"p1","dry_run":false}'
  call part-key-real canary '{"partition_key":"p1","dry_run":false,"note":"bulk-key"}'
  call part-window-real canary \
    '{"partition_date_start":"2026-12-03T00:00:00Z","partition_date_end":"2026-12-03T00:00:00Z","dry_run":false}'
  call mapped-dry example_task_state_store_mapped \
    '{"dag_runs":[{"dag_run_id":"mapped_bulk"}],"dry_run":true}'
  call mapped-real example_task_state_store_mapped \
    '{"dag_runs":[{"dag_run_id":"mapped_bulk"}],"dry_run":false,"note":"bulk mapped"}'
  call viewer '~' \
    '{"dag_runs":[{"dag_id":"canary","dag_run_id":"bulk_1"}],"dry_run":false}' "$VIEWER"
  printf '### runs-after\n'
  psql_q "select dr.dag_id || '|' || dr.run_id || '|' || coalesce(dr.state, '-') || '|' || dr.clear_number || '|' ||
                 coalesce(dr.partition_key, '-') || '|' ||
                 case when dr.partition_date is null then '-' else 'pdate' end || '|' ||
                 coalesce(n.content, '-')
            from dag_run dr left join dag_run_note n on n.dag_run_id = dr.id
           where dr.run_id like 'bulk\_%' or dr.run_id like 'part\_%' or dr.run_id = 'mapped_bulk'
           order by dr.dag_id, dr.run_id"
  printf '### tis-after\n'
  psql_q "select run_id || '|' || task_id || '|' || region_index || '|' ||
                 case when region_id = '00000000-0000-0000-0000-000000000000'::uuid then 'S' else 'R' end || '|' ||
                 try_number || '|' || coalesce(state, '-') || '|' || coalesce(working_set::text, '-') || '|' ||
                 coalesce(archived_reason, '-') || '|' || max_tries || '|' || pool || '|' ||
                 coalesce(pool_slots::text, '-') || '|' || queue || '|' || coalesce(priority_weight::text, '-') || '|' ||
                 coalesce(executor, '-') || '|' ||
                 case when executor_config = decode('80057d942e', 'hex') then 'empty'
                      when executor_config is null then 'null'
                      else encode(executor_config, 'hex') end || '|' ||
                 coalesce(dag_version_id::text, '-')
            from task_instance
           where run_id like 'bulk\_%' or run_id like 'part\_%' or run_id = 'mapped_bulk'
           order by dag_id, run_id, task_id, region_index, try_number" |
    sed -E 's/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/<uuid>/g'
  printf '### audit\n'
  psql_q "select event || '|' || coalesce(dag_id, '-') || '|' || coalesce(run_id, '-') || '|' ||
                 coalesce(owner, '-') || '|' || extra
            from log where event = 'clear_dag_runs' order by id"
} > /tmp/bulk-clear-out.txt
if [ "$MODE" = "--rust" ] && [ -s "$FALLBACK_LOG" ]; then
  echo "bulk-clear fell back to the original:" >&2
  cat "$FALLBACK_LOG" >&2
  exit 1
fi
cat /tmp/bulk-clear-out.txt
