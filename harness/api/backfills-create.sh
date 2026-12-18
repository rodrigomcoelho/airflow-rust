#!/usr/bin/env bash
# `POST /backfills` + `/dry_run`: the native create (queued Runs, BackfillDagRun rows, the
# "already exists/in flight" entries), the dry-run filter, the business 400/404/409s, the proxy
# shapes and the audit rows. The scheduler is stopped so the queued Runs stay put.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
BASE="http://localhost:8080"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  (PORT=18080 sh scripts/run-rust-server.sh > /tmp/backfills-create-front.log 2>&1 &)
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
$COMPOSE stop airflow-scheduler >/dev/null
REST="$(cat .dev-token)"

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
  # Proxy shapes: profile fields and bodies the engine declines.
  call proxy-reprocess POST /api/v2/backfills \
    '{"dag_id":"asset_produces_1","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-03T00:00:00Z","reprocess_behavior":"failed"}'
  call proxy-conf POST /api/v2/backfills \
    '{"dag_id":"asset_with_extra_by_context","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-02T00:00:00Z","dag_run_conf":{"x":1}}'
  call proxy-drain POST /api/v2/backfills \
    '{"dag_id":"example_branch_datetime_operator","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-02T00:00:00Z","drain_dag":true}'
  call bad-max POST /api/v2/backfills \
    '{"dag_id":"example_branch_datetime_operator_2","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-02T00:00:00Z","max_active_runs":0}'
  call missing-field POST /api/v2/backfills '{"from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-02T00:00:00Z"}'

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
} > /tmp/backfills-create-out.txt
cat /tmp/backfills-create-out.txt
