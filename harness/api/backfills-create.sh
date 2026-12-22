#!/usr/bin/env bash
# `POST /backfills` + `/dry_run`: the native create (queued Runs, BackfillDagRun rows, the
# "already exists/in flight" entries), the dry-run filter, the business 400/404/409s, the legacy
# edge shapes and the audit rows. The scheduler is stopped so the queued Runs stay put.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
BASE="http://localhost:8080"
FALLBACK_LOG=/tmp/backfills-create-fallback.log
CHILD_LOG=/tmp/backfills-create-child.log
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG" "$CHILD_LOG"
  : > "$CHILD_LOG"
  child_b64=$(base64 < scripts/backfill_timetable_child.py | tr -d '\n')
  cat > /tmp/backfills-create-child.sh <<EOF
#!/usr/bin/env bash
printf 'spawn\n' >> "$CHILD_LOG"
exec docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml exec -T airflow-apiserver python3 -c "import base64;exec(base64.b64decode('$child_b64'))"
EOF
  chmod +x /tmp/backfills-create-child.sh
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" \
    RUST_API_BACKFILL_CHILD="sh /tmp/backfills-create-child.sh" \
    sh scripts/run-rust-server.sh > /tmp/backfills-create-front.log 2>&1 &)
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
  rm -f dags/backfill_partition_probe.py
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
}
trap cleanup EXIT

cp harness/api/fixtures/backfill_partition_probe.py dags/backfill_partition_probe.py
sh scripts/db-reset.sh >/dev/null
$COMPOSE stop airflow-scheduler >/dev/null
for _ in $(seq 1 60); do
  $COMPOSE exec -T airflow-dag-processor airflow dags reserialize >/dev/null 2>&1 || true
  [ "$(psql_q "select count(*) from dag where dag_id = 'backfill_partition_probe'")" = "1" ] && break
  sleep 5
done
[ "$(psql_q "select count(*) from dag where dag_id = 'backfill_partition_probe'")" = "1" ] || {
  echo "backfill_partition_probe was not parsed" >&2
  exit 1
}
REST="$(cat .dev-token)"

create_existing_run() {
  local dag="$1" run="$2" date="$3" state="$4"
  curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
    -d "{\"dag_run_id\":\"$run\",\"logical_date\":\"$date\"}" \
    "$BASE/api/v2/dags/$dag/dagRuns"
  psql_q "update dag_run set state='$state' where dag_id='$dag' and run_id='$run';
          update task_instance set state='success' where dag_id='$dag' and run_id='$run'" >/dev/null
}
create_existing_run example_branch_datetime_operator_3 repro_failed_run 2026-11-01T00:00:00Z failed
create_existing_run example_branch_labels repro_completed_run 2026-11-01T00:00:00Z success

COMPRESSED_TARGET=$(psql_q "select s.id from serialized_dag s
                               join dag_version v on v.id = s.dag_version_id
                              where v.dag_id = 'example_branch_dop_operator_v3'
                              order by v.version_number desc limit 1")
COMPRESSED_HEX=$(psql_q "select data::text from serialized_dag where id = '$COMPRESSED_TARGET'" |
  .venv/bin/python -c 'import sys, zlib; print(zlib.compress(sys.stdin.read().rstrip("\n").encode()).hex())')
psql_q "update serialized_dag set data = null, data_compressed = decode('$COMPRESSED_HEX', 'hex')
         where id = '$COMPRESSED_TARGET'" >/dev/null

call() {
  local label="$1" method="$2" path="$3" body="${4:-}"
  printf '### %s\n' "$label"
  if [ -n "$body" ]; then
    curl -sS -o /tmp/backfills-create-body.json -w 'status=%{http_code}\n' -X "$method" \
      -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' -d "$body" "$BASE$path"
  else
    curl -sS -o /tmp/backfills-create-body.json -w 'status=%{http_code}\n' -X "$method" \
      -H "Authorization: Bearer $REST" "$BASE$path"
  fi
  .venv/bin/python -m json.tool /tmp/backfills-create-body.json 2>/dev/null |
    sed -E 's/"(created_at|updated_at)": "[^"]*"/"\1": "<ts>"/' ||
    cat /tmp/backfills-create-body.json
  echo
}

{
  call dry-run POST /api/v2/backfills/dry_run \
    '{"dag_id":"example_bash_operator","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-04T00:00:00Z"}'
  call create POST /api/v2/backfills \
    '{"dag_id":"example_bash_operator","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-04T00:00:00Z"}'
  call create-again POST /api/v2/backfills \
    '{"dag_id":"example_bash_operator","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-04T00:00:00Z"}'
  call dry-run-after POST /api/v2/backfills/dry_run \
    '{"dag_id":"example_bash_operator","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-04T00:00:00Z"}'
  call reverse POST /api/v2/backfills \
    '{"dag_id":"example_branch_operator","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-03T00:00:00Z","run_backwards":true,"max_active_runs":2}'
  call future POST /api/v2/backfills \
    '{"dag_id":"example_branch_labels","from_date":"2027-01-01T00:00:00Z","to_date":"2027-01-02T00:00:00Z"}'
  call from-after-to POST /api/v2/backfills \
    '{"dag_id":"example_branch_labels","from_date":"2026-11-03T00:00:00Z","to_date":"2026-11-02T00:00:00Z"}'
  call no-runs POST /api/v2/backfills \
    '{"dag_id":"example_branch_labels","from_date":"2026-11-01T01:00:00Z","to_date":"2026-11-01T01:30:00Z"}'
  call non-periodic POST /api/v2/backfills \
    '{"dag_id":"canary","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-04T00:00:00Z"}'
  call missing-dag POST /api/v2/backfills \
    '{"dag_id":"nope","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-04T00:00:00Z"}'
  # Full bodies: profile fields, conf and drain.
  call legacy-reprocess POST /api/v2/backfills \
    '{"dag_id":"asset_produces_1","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-03T00:00:00Z","reprocess_behavior":"failed"}'
  call legacy-conf POST /api/v2/backfills \
    '{"dag_id":"asset_with_extra_by_context","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-02T00:00:00Z","dag_run_conf":{"x":1}}'
  call legacy-drain POST /api/v2/backfills \
    '{"dag_id":"example_branch_datetime_operator","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-02T00:00:00Z","drain_dag":true}'
  call reprocess-failed POST /api/v2/backfills \
    '{"dag_id":"example_branch_datetime_operator_3","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-02T00:00:00Z","reprocess_behavior":"failed"}'
  call reprocess-completed POST /api/v2/backfills \
    '{"dag_id":"example_branch_labels","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-02T00:00:00Z","reprocess_behavior":"completed","run_on_latest_version":false}'
  call malformed-extra POST /api/v2/backfills \
    '{"dag_id":"example_branch_datetime_operator_2","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-02T00:00:00Z","extra":1}'
  call malformed-reprocess POST /api/v2/backfills \
    '{"dag_id":"example_branch_datetime_operator_2","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-02T00:00:00Z","reprocess_behavior":"bogus"}'
  call malformed-conf-shape POST /api/v2/backfills \
    '{"dag_id":"example_branch_datetime_operator_2","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-02T00:00:00Z","dag_run_conf":[]}'
  call malformed-conf-reserved POST /api/v2/backfills \
    '{"dag_id":"example_branch_datetime_operator_2","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-02T00:00:00Z","dag_run_conf":{"a":[{"__type":"x"}]}}'
  call malformed-date POST /api/v2/backfills \
    '{"dag_id":"example_branch_datetime_operator_2","from_date":"x","to_date":"2026-11-02T00:00:00Z"}'
  call malformed-dag-type POST /api/v2/backfills \
    '{"dag_id":1,"from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-02T00:00:00Z"}'
  call malformed-bool POST /api/v2/backfills \
    '{"dag_id":"example_branch_datetime_operator_2","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-02T00:00:00Z","run_backwards":null}'
  call bad-max POST /api/v2/backfills \
    '{"dag_id":"example_branch_datetime_operator_2","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-02T00:00:00Z","max_active_runs":0}'
  call missing-field POST /api/v2/backfills '{"from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-02T00:00:00Z"}'

  if [ "$MODE" = "--rust" ] && [ -s "$CHILD_LOG" ]; then
    echo "built-in timetable requests spawned the timetable child" >&2
    exit 1
  fi
  call custom-dry-run POST /api/v2/backfills/dry_run \
    '{"dag_id":"example_workday_timetable","from_date":"2026-11-02T00:00:00Z","to_date":"2026-11-04T00:00:00Z"}'
  if [ "$MODE" = "--rust" ] && [ "$(wc -l < "$CHILD_LOG" | tr -d ' ')" != "1" ]; then
    echo "custom timetable dry-run did not spawn exactly one child" >&2
    exit 1
  fi
  call custom-create POST /api/v2/backfills \
    '{"dag_id":"example_workday_timetable","from_date":"2026-11-02T00:00:00Z","to_date":"2026-11-04T00:00:00Z"}'
  if [ "$MODE" = "--rust" ] && [ "$(wc -l < "$CHILD_LOG" | tr -d ' ')" != "2" ]; then
    echo "custom timetable create did not spawn exactly one child" >&2
    exit 1
  fi
  call partition-dry-run POST /api/v2/backfills/dry_run \
    '{"dag_id":"backfill_partition_probe","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-03T00:00:00Z"}'
  call partition-create POST /api/v2/backfills \
    '{"dag_id":"backfill_partition_probe","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-03T00:00:00Z"}'
  call compressed-dry-run POST /api/v2/backfills/dry_run \
    '{"dag_id":"example_branch_dop_operator_v3","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-01T00:02:00Z"}'
  call compressed-create POST /api/v2/backfills \
    '{"dag_id":"example_branch_dop_operator_v3","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-01T00:02:00Z"}'

  printf '### backfills\n'
  psql_q "select dag_id || '|' || from_date || '|' || to_date || '|' || dag_run_conf::text || '|' ||
                 is_paused || '|' || reprocess_behavior || '|' || max_active_runs || '|' ||
                 coalesce(triggering_user_name, '-') || '|' || (completed_at is null)
          from backfill where dag_id in ('example_bash_operator','example_branch_operator')
          order by id"
  printf '### associations\n'
  psql_q "select coalesce(d.run_id, '-') || '|' || coalesce(r.exception_reason, '-') || '|' ||
                 r.logical_date || '|' || r.sort_ordinal
          from backfill_dag_run r
          join backfill b on b.id = r.backfill_id
          left join dag_run d on d.id = r.dag_run_id
          where b.dag_id in ('example_bash_operator','example_branch_operator')
          order by b.dag_id, r.sort_ordinal"
  printf '### runs\n'
  psql_q "select run_id || '|' || run_type || '|' || triggered_by || '|' || state || '|' ||
                 (backfill_id is not null) || '|' || logical_date || '|' || run_after || '|' ||
                 data_interval_start || '|' || data_interval_end || '|' || (start_date is null) || '|' ||
                 coalesce(bundle_version, '-') || '|' || (created_dag_version_id is not null) || '|' ||
                 conf::text
          from dag_run where backfill_id is not null
            and dag_id in ('example_bash_operator','example_branch_operator')
          order by dag_id, logical_date"
  printf '### tis\n'
  psql_q "select count(*) from task_instance where run_id like 'backfill__%'"
  printf '### audit\n'
  psql_q "select event || '|' || dag_id || '|' || owner || '|' || owner_display_name || '|' || extra
          from log where event = 'create_backfill'
            and dag_id in ('example_bash_operator','example_branch_operator')
          order by id"
  printf '### drain\n'
  psql_q "select dag_id || '|' || is_paused || '|' || is_draining
          from dag where dag_id = 'example_branch_datetime_operator'"
  printf '### reprocess\n'
  psql_q "select dag_id || '|' || reprocess_behavior || '|' || dag_run_conf::text
          from backfill
          where dag_id in ('example_branch_datetime_operator_3','example_branch_labels')
          order by dag_id"
  psql_q "select b.dag_id || '|' || coalesce(d.run_id, '-') || '|' || coalesce(r.exception_reason, '-') || '|' ||
                 r.logical_date || '|' || r.sort_ordinal
          from backfill_dag_run r
          join backfill b on b.id = r.backfill_id
          left join dag_run d on d.id = r.dag_run_id
          where b.dag_id in ('example_branch_datetime_operator_3','example_branch_labels')
          order by b.dag_id, r.sort_ordinal"
  printf '### reprocess-runs\n'
  psql_q "select dag_id || '|' || run_id || '|' || run_type || '|' || triggered_by || '|' || state || '|' ||
                 (backfill_id is not null) || '|' || logical_date || '|' || (start_date is null) || '|' || conf::text
          from dag_run
          where dag_id in ('example_branch_datetime_operator_3','example_branch_labels')
          order by dag_id, logical_date"
  printf '### reprocess-tis\n'
  psql_q "select dag_id || '|' || coalesce(working_set::text, 'null') || '|' || coalesce(state, 'null') || '|' || count(*)
          from task_instance
          where dag_id in ('example_branch_datetime_operator_3','example_branch_labels')
          group by dag_id, working_set, state
          order by dag_id, working_set nulls last, state"
  printf '### custom\n'
  psql_q "select dag_id || '|' || reprocess_behavior || '|' || max_active_runs
          from backfill where dag_id = 'example_workday_timetable'"
  psql_q "select run_id || '|' || run_type || '|' || triggered_by || '|' || state || '|' || logical_date || '|' ||
                 run_after || '|' || data_interval_start || '|' || data_interval_end || '|' || conf::text
          from dag_run where dag_id = 'example_workday_timetable' order by logical_date"
  psql_q "select coalesce(d.run_id, '-') || '|' || r.logical_date || '|' || r.sort_ordinal
          from backfill_dag_run r
          join backfill b on b.id = r.backfill_id
          left join dag_run d on d.id = r.dag_run_id
          where b.dag_id = 'example_workday_timetable' order by r.sort_ordinal"
  printf '### partition\n'
  psql_q "select dag_id || '|' || reprocess_behavior
          from backfill where dag_id = 'backfill_partition_probe'"
  psql_q "select regexp_replace(run_id, '__[A-Za-z0-9]{8}$', '__<rand>') || '|' || run_type || '|' ||
                 triggered_by || '|' || state || '|' || coalesce(logical_date::text, '-') || '|' ||
                 partition_key || '|' || partition_date || '|' || run_after || '|' ||
                 coalesce(data_interval_start::text, '-') || '|' || coalesce(data_interval_end::text, '-') || '|' ||
                 (backfill_id is not null) || '|' || conf::text
          from dag_run where dag_id = 'backfill_partition_probe' order by partition_date"
  psql_q "select coalesce(regexp_replace(d.run_id, '__[A-Za-z0-9]{8}$', '__<rand>'), '-') || '|' ||
                 coalesce(r.exception_reason, '-') || '|' || coalesce(r.logical_date::text, '-') || '|' ||
                 r.partition_key || '|' || r.sort_ordinal
          from backfill_dag_run r
          join backfill b on b.id = r.backfill_id
          left join dag_run d on d.id = r.dag_run_id
          where b.dag_id = 'backfill_partition_probe' order by r.sort_ordinal"
  printf '### compressed\n'
  psql_q "select dag_id || '|' || reprocess_behavior
          from backfill where dag_id = 'example_branch_dop_operator_v3'"
  psql_q "select run_id || '|' || run_type || '|' || triggered_by || '|' || state || '|' ||
                 logical_date || '|' || run_after || '|' || conf::text
          from dag_run where dag_id = 'example_branch_dop_operator_v3' order by logical_date"
} > /tmp/backfills-create-out.txt
if [ "$MODE" = "--rust" ] && [ -s "$FALLBACK_LOG" ] &&
   grep -E '/api/v2/backfills' "$FALLBACK_LOG" >/dev/null; then
  echo "the backfill routes fell back to the original:" >&2
  cat "$FALLBACK_LOG" >&2
  exit 1
fi
cat /tmp/backfills-create-out.txt
