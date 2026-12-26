#!/usr/bin/env bash
# `GET /dags/{dag}/dagVersions/diff`: the native observed-state diff against two stored versions.
# Admin (values disclosed) and a role without `DAG Code` (redacted), the truncation bound, the
# reversed order, the 404/400/422s and the provenance mapping.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
BASE="http://localhost:8080"
FALLBACK_LOG=/tmp/dag-version-diff-fallback.log
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/dag-version-diff-front.log 2>&1 &)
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
  rm -f dags/diff_probe.py
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
rm -f dags/diff_probe.py

version() {
  psql_q "select coalesce(max(version_number), 0) from dag_version where dag_id = 'diff_probe'"
}
reserialize() {
  $COMPOSE exec -T airflow-dag-processor airflow dags reserialize >/dev/null 2>&1 || true
}
wait_version() {
  for _ in $(seq 1 30); do
    [ "$(version)" -ge "$1" ] && return 0
    # The processor skips a write within `min_serialized_dag_update_interval` (30 s), so retry.
    reserialize
    sleep 5
  done
  echo "diff_probe did not reach version $1" >&2
  exit 1
}

REST="$(cat .dev-token)"
cp harness/api/fixtures/diff_probe_v1.py dags/diff_probe.py
reserialize
wait_version 1
# A version with no task instance is updated in place (`serialized_dag.py:742-797`), so pin
# version 1 with a run before the file changes.
curl -sS -o /dev/null -X PATCH -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"is_paused":true}' "$BASE/api/v2/dags/diff_probe"
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"diff_base","logical_date":"2026-11-21T00:00:00Z"}' \
  "$BASE/api/v2/dags/diff_probe/dagRuns"
for _ in $(seq 1 90); do
  tasks=$(psql_q "select count(*) from task_instance where dag_id = 'diff_probe' and run_id = 'diff_base'")
  [ "${tasks:-0}" -ge 3 ] && break
  sleep 2
done
cp harness/api/fixtures/diff_probe_v2.py dags/diff_probe.py
reserialize
wait_version 2
[ "$(version)" -eq 2 ] || { echo "diff_probe has stray versions" >&2; exit 1; }

psql_q "update dag_version set bundle_version = 'commit-a', version_data = '{\"commit\":\"aaa\"}'
         where dag_id = 'diff_probe' and version_number = 1" >/dev/null
psql_q "update dag_version set bundle_version = 'commit-b', version_data = '{\"commit\":\"bbb\",\"extra\":1}'
         where dag_id = 'diff_probe' and version_number = 2" >/dev/null

$COMPOSE exec -T airflow-apiserver airflow roles create version_only >/dev/null 2>&1 || true
$COMPOSE exec -T airflow-apiserver airflow roles add-perms version_only -a can_read -r "DAGs" "DAG Versions" >/dev/null 2>&1
$COMPOSE exec -T airflow-apiserver airflow users create --username diff_limited --firstname Diff \
  --lastname Limited --email diff@example.com --role version_only --password diffpw >/dev/null 2>&1
LIMITED=$(curl -sS -X POST -H 'Content-Type: application/json' \
  -d '{"username":"diff_limited","password":"diffpw"}' "$BASE/auth/token" \
  | .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')

call() {
  local label="$1" url="$2" token="${3:-$REST}"
  printf '### %s\n' "$label"
  curl -sS -o /tmp/dag-version-diff-body.json -w 'status=%{http_code}\n' \
    -H "Authorization: Bearer $token" "$BASE$url"
  .venv/bin/python -m json.tool /tmp/dag-version-diff-body.json 2>/dev/null || cat /tmp/dag-version-diff-body.json
  echo
}

{
  call same '/api/v2/dags/diff_probe/dagVersions/diff?base_version_number=1&target_version_number=1'
  call forward '/api/v2/dags/diff_probe/dagVersions/diff?base_version_number=1&target_version_number=2'
  call reversed '/api/v2/dags/diff_probe/dagVersions/diff?base_version_number=2&target_version_number=1'
  call bound-3 '/api/v2/dags/diff_probe/dagVersions/diff?base_version_number=1&target_version_number=2&max_changes=3'
  call redacted '/api/v2/dags/diff_probe/dagVersions/diff?base_version_number=1&target_version_number=2' "$LIMITED"
  call redacted-bound '/api/v2/dags/diff_probe/dagVersions/diff?base_version_number=1&target_version_number=2&max_changes=2' "$LIMITED"
  call missing-target '/api/v2/dags/diff_probe/dagVersions/diff?base_version_number=2&target_version_number=99'
  call missing-dag '/api/v2/dags/nope/dagVersions/diff?base_version_number=1&target_version_number=2'
  call too-big '/api/v2/dags/diff_probe/dagVersions/diff?base_version_number=1&target_version_number=2147483648'
  call zero '/api/v2/dags/diff_probe/dagVersions/diff?base_version_number=0&target_version_number=2'
  call zero-bound '/api/v2/dags/diff_probe/dagVersions/diff?base_version_number=1&target_version_number=2&max_changes=0'
  call big-bound '/api/v2/dags/diff_probe/dagVersions/diff?base_version_number=1&target_version_number=2&max_changes=5001'
  call not-a-number '/api/v2/dags/diff_probe/dagVersions/diff?base_version_number=x&target_version_number=2'

  # Stored shapes the engine answers as `unavailable`, plus the legacy paths: the target payload is
  # edited in place and restored between calls.
  DIFF='/api/v2/dags/diff_probe/dagVersions/diff?base_version_number=1&target_version_number=2'
  TARGET="(select id from dag_version where dag_id = 'diff_probe' and version_number = 2)"
  TARGET_SERIALIZED=$(psql_q "select id from serialized_dag where dag_version_id = $TARGET")
  psql_q "drop table if exists diff_probe_backup;
          create table diff_probe_backup as select s.* from serialized_dag s
          where s.dag_version_id = $TARGET" >/dev/null
  mutate() { psql_q "update serialized_dag set data = $1 where dag_version_id = $TARGET" >/dev/null; }
  restore_data() {
    psql_q "update serialized_dag s set data = b.data, data_compressed = b.data_compressed
              from diff_probe_backup b where s.id = b.id" >/dev/null
  }

  mutate "jsonb_set(data, '{__version}', '4')"
  call version-4 "$DIFF"
  restore_data
  mutate "data - '__version'"
  call version-missing "$DIFF"
  restore_data
  mutate "jsonb_set(data, '{dag}', '\"not-an-object\"')"
  call bad-dag "$DIFF"
  restore_data
  mutate "jsonb_set(data, '{__version}', '2')"
  call version-2 "$DIFF"
  restore_data
  mutate "jsonb_set(data, '{client_defaults}', '{\"tasks\": {}}')"
  call client-defaults "$DIFF"
  restore_data
  mutate "jsonb_set(data, '{client_defaults}', '{\"tasks\": {\"owner\": \"client\", \"retries\": 2, \"max_active_tis_per_dag\": 1}}')"
  call client-defaults-tasks "$DIFF"
  restore_data
  mutate "jsonb_set(data, '{__version}', '1')"
  call version-1 "$DIFF"
  restore_data
  mutate "jsonb_set(data - 'timetable', '{__version}', '1') || '{\"schedule_interval\":\"@daily\",\"timezone\":\"UTC\"}'::jsonb"
  call version-1-schedule "$DIFF"
  restore_data
  COMPRESSED_HEX=$(psql_q "select data::text from serialized_dag where id = '$TARGET_SERIALIZED'" |
    .venv/bin/python -c 'import sys, zlib; print(zlib.compress(sys.stdin.read().rstrip("\n").encode()).hex())')
  psql_q "update serialized_dag set data = null, data_compressed = decode('$COMPRESSED_HEX', 'hex')
           where id = '$TARGET_SERIALIZED'" >/dev/null
  call compressed "$DIFF"
  psql_q "update serialized_dag set data_compressed = decode('00', 'hex')
           where id = '$TARGET_SERIALIZED'" >/dev/null
  call compressed-invalid "$DIFF"
  restore_data
  psql_q "delete from serialized_dag where dag_version_id = $TARGET" >/dev/null
  call dag-missing "$DIFF"
  psql_q "insert into serialized_dag select * from diff_probe_backup" >/dev/null
  call forward-again "$DIFF"

  # The deadline UUIDs in the stored payload are resolved through `deadline_alert` before the
  # comparison (`_get_serialized_diff_data`).
  BASE_VERSION="(select id from dag_version where dag_id = 'diff_probe' and version_number = 1)"
  BASE_SERIALIZED=$(psql_q "select id from serialized_dag where dag_version_id = $BASE_VERSION")
  TARGET_SERIALIZED=$(psql_q "select id from serialized_dag where dag_version_id = $TARGET")
  psql_q "insert into deadline_alert (id, created_at, serialized_dag_id, name, reference, interval, callback_def)
          values ('11111111-1111-7111-8111-111111111111', now(), '$BASE_SERIALIZED', 'probe-base',
                  '{\"reference_type\": \"DagRunQueuedAtDeadline\"}',
                  '{\"__classname__\": \"datetime.timedelta\", \"__version__\": 2, \"__data__\": 30.0}',
                  '{\"__classname__\": \"airflow.sdk.definitions.callback.AsyncCallback\", \"__version__\": 0,
                    \"__data__\": {\"path\": \"probe.notify\", \"kwargs\": {}, \"queue\": null}}')" >/dev/null
  psql_q "insert into deadline_alert (id, created_at, serialized_dag_id, name, reference, interval, callback_def)
          values ('22222222-2222-7222-8222-222222222222', now(), '$TARGET_SERIALIZED', 'probe-target',
                  '{\"reference_type\": \"DagRunQueuedAtDeadline\"}',
                  '{\"__classname__\": \"datetime.timedelta\", \"__version__\": 2, \"__data__\": 60.0}',
                  '{\"__classname__\": \"airflow.sdk.definitions.callback.AsyncCallback\", \"__version__\": 0,
                    \"__data__\": {\"path\": \"probe.notify\", \"kwargs\": {}, \"queue\": null}}')" >/dev/null
  psql_q "update serialized_dag set data = jsonb_set(data, '{dag,deadline}',
            '[\"11111111-1111-7111-8111-111111111111\"]'::jsonb) where id = '$BASE_SERIALIZED'" >/dev/null
  psql_q "update serialized_dag set data = jsonb_set(data, '{dag,deadline}',
            '[\"22222222-2222-7222-8222-222222222222\"]'::jsonb) where id = '$TARGET_SERIALIZED'" >/dev/null
  call deadline-values "$DIFF"
  call deadline-redacted "$DIFF" "$LIMITED"
  psql_q "delete from deadline_alert where id = '22222222-2222-7222-8222-222222222222'" >/dev/null
  call deadline-missing "$DIFF"
  psql_q "insert into deadline_alert (id, created_at, serialized_dag_id, name, reference, interval, callback_def)
          values ('22222222-2222-7222-8222-222222222222', now(), '$TARGET_SERIALIZED', 'probe-target',
                  '{\"reference_type\": \"DagRunQueuedAtDeadline\"}',
                  '{\"__classname__\": \"datetime.timedelta\", \"__version__\": 2, \"__data__\": 60.0}',
                  '{\"__classname__\": \"airflow.sdk.definitions.callback.AsyncCallback\", \"__version__\": 0,
                    \"__data__\": {\"path\": \"probe.notify\", \"kwargs\": {}, \"queue\": null}}')" >/dev/null
} > /tmp/dag-version-diff-out.txt
if [ "$MODE" = "--rust" ] && [ -s "$FALLBACK_LOG" ] &&
   grep -E '/dagVersions/diff' "$FALLBACK_LOG" >/dev/null; then
  echo "the DagVersion diff route fell back to the original:" >&2
  cat "$FALLBACK_LOG" >&2
  exit 1
fi
cat /tmp/dag-version-diff-out.txt
