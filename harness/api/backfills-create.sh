#!/usr/bin/env bash
# `POST /backfills` + `/dry_run`: the native create (queued Runs, BackfillDagRun rows, the
# "already exists/in flight" entries), the dry-run filter, the business 400/404/409s, the legacy
# edge shapes and the audit rows. The scheduler is stopped so the queued Runs stay put.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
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
  rm -f dags/backfill_partition_probe.py dags/backfill_reprocess_probe.py dags/backfill_asset_custom_probe.py \
        dags/backfill_defaults_probe.py dags/backfill_executor_probe.py
  psql_q "drop trigger if exists backfill_race_probe on dag_run;
          drop function if exists backfill_race_probe();
          drop trigger if exists backfill_slow_insert on backfill;
          drop function if exists backfill_slow_insert()" >/dev/null 2>&1 || true
  $COMPOSE start airflow-scheduler airflow-dag-processor >/dev/null 2>&1 || true
}
trap cleanup EXIT

cp harness/api/fixtures/backfill_partition_probe.py dags/backfill_partition_probe.py
cp harness/api/fixtures/backfill_reprocess_probe_v1.py dags/backfill_reprocess_probe.py
cp harness/api/fixtures/backfill_asset_custom_probe.py dags/backfill_asset_custom_probe.py
cp harness/api/fixtures/backfill_defaults_probe.py dags/backfill_defaults_probe.py
cp harness/api/fixtures/backfill_executor_probe.py dags/backfill_executor_probe.py
sh scripts/db-reset.sh >/dev/null
# `reserialize` must be the only writer of the probe Dags. Racing the Dag processor on a first write
# can leave a probe at version 2, which shifts the compared version numbers and lets the "reached
# version 2" wait below pass before the second file is parsed.
$COMPOSE stop airflow-scheduler airflow-dag-processor >/dev/null
for _ in $(seq 1 60); do
  $COMPOSE exec -T airflow-apiserver airflow dags reserialize >/dev/null 2>&1 || true
  [ "$(psql_q "select count(*) from dag where dag_id in
        ('backfill_partition_probe','backfill_reprocess_probe','backfill_asset_custom_probe','backfill_asset_and_custom_probe',
         'backfill_defaults_probe','backfill_executor_probe')")" = "6" ] && break
  sleep 5
done
[ "$(psql_q "select count(*) from dag where dag_id in
      ('backfill_partition_probe','backfill_reprocess_probe','backfill_asset_custom_probe','backfill_asset_and_custom_probe',
       'backfill_defaults_probe','backfill_executor_probe')")" = "6" ] || {
  echo "backfill fixtures were not parsed" >&2
  exit 1
}
psql_q "insert into slot_pool (pool, slots, description, include_deferred, team_name)
        values ('probe_pool', 5, 'probe', false, null) on conflict (pool) do nothing" >/dev/null
REST="$(cat .dev-token)"

create_existing_run() {
  local dag="$1" run="$2" date="$3" state="$4" base="${5:-$BASE}"
  # A Dag that is still stale answers 404: retry, and never go on without the Run.
  local code
  for _ in $(seq 1 30); do
    code=$(curl -sS -o /dev/null -w '%{http_code}' -X POST -H "Authorization: Bearer $REST" \
      -H 'Content-Type: application/json' -d "{\"dag_run_id\":\"$run\",\"logical_date\":\"$date\"}" \
      "$base/api/v2/dags/$dag/dagRuns")
    [ "$code" = "404" ] || break
    sleep 2
  done
  [ "$code" = "200" ] || { echo "run $run of $dag was not created (HTTP $code)" >&2; exit 1; }
  psql_q "update dag_run set state='$state' where dag_id='$dag' and run_id='$run';
          update task_instance set state='success' where dag_id='$dag' and run_id='$run'" >/dev/null
}
create_existing_run example_branch_datetime_operator_3 repro_failed_run 2026-11-01T00:00:00Z failed
create_existing_run example_branch_labels repro_completed_run 2026-11-01T00:00:00Z success
create_existing_run backfill_reprocess_probe repro_probe_run 2026-11-18T00:00:00Z success
psql_q "update dag_run set bundle_version='probe-v1'
         where dag_id='backfill_reprocess_probe' and run_id='repro_probe_run'" >/dev/null
cp harness/api/fixtures/backfill_reprocess_probe_v2.py dags/backfill_reprocess_probe.py
for _ in $(seq 1 40); do
  $COMPOSE exec -T airflow-apiserver airflow dags reserialize >/dev/null 2>&1 || true
  [ "$(psql_q "select coalesce(max(version_number), 0) from dag_version where dag_id = 'backfill_reprocess_probe'")" -ge "2" ] && break
  sleep 5
done
[ "$(psql_q "select coalesce(max(version_number), 0) from dag_version where dag_id = 'backfill_reprocess_probe'")" -ge "2" ] || {
  echo "backfill_reprocess_probe did not reach version 2" >&2
  exit 1
}
create_existing_run backfill_reprocess_probe repro_mapped_run 2026-11-19T00:00:00Z success
psql_q "update dag_run set bundle_version='probe-v2'
         where dag_id='backfill_reprocess_probe' and run_id='repro_mapped_run'" >/dev/null

# Parse the defaults probe with non-default config so its client_defaults carries retries/queue.
for _ in $(seq 1 20); do
  $COMPOSE exec -T -e AIRFLOW__CORE__DEFAULT_TASK_RETRIES=4 \
    -e AIRFLOW__OPERATORS__DEFAULT_QUEUE=probe_default_queue \
    airflow-apiserver airflow dags reserialize -B dags-folder >/dev/null 2>&1 || true
  defaults=$(psql_q "select coalesce(s.data->'client_defaults'->'tasks'->>'retries', '') || '|' ||
                            coalesce(s.data->'client_defaults'->'tasks'->>'queue', '')
                     from dag_version v join serialized_dag s on s.dag_version_id = v.id
                     where v.dag_id = 'backfill_defaults_probe'
                     order by v.version_number desc limit 1")
  [ "$defaults" = "4|probe_default_queue" ] && break
  sleep 2
done
[ "$(psql_q "select coalesce(s.data->'client_defaults'->'tasks'->>'retries', '') || '|' ||
                    coalesce(s.data->'client_defaults'->'tasks'->>'queue', '')
             from dag_version v join serialized_dag s on s.dag_version_id = v.id
             where v.dag_id = 'backfill_defaults_probe'
             order by v.version_number desc limit 1")" = "4|probe_default_queue" ] || {
  echo "backfill_defaults_probe was not parsed with config defaults" >&2
  exit 1
}
DEFAULTS_VERSION=$(psql_q "select v.id from dag_version v
                              join serialized_dag s on s.dag_version_id = v.id
                             where v.dag_id = 'backfill_defaults_probe'
                               and s.data->'client_defaults'->'tasks'->>'retries' = '4'
                               and s.data->'client_defaults'->'tasks'->>'queue' = 'probe_default_queue'
                             order by v.version_number desc limit 1")
EXECUTOR_VERSION=$(psql_q "select v.id from dag_version v
                              join serialized_dag s on s.dag_version_id = v.id
                             where v.dag_id = 'backfill_executor_probe'
                               and s.data->'client_defaults'->'tasks'->>'retries' = '4'
                               and s.data->'client_defaults'->'tasks'->>'queue' = 'probe_default_queue'
                             order by v.version_number desc limit 1")
create_existing_run backfill_defaults_probe repro_defaults_run 2026-11-21T00:00:00Z success http://localhost:8080
psql_q "update dag_run set bundle_version='defaults-probe', created_dag_version_id='$DEFAULTS_VERSION'::uuid
         where dag_id='backfill_defaults_probe' and run_id='repro_defaults_run'" >/dev/null
create_existing_run backfill_executor_probe repro_executor_run 2026-11-22T00:00:00Z success http://localhost:8080
psql_q "update dag_run set bundle_version='executor-probe', created_dag_version_id='$EXECUTOR_VERSION'::uuid
         where dag_id='backfill_executor_probe' and run_id='repro_executor_run'" >/dev/null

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
    '{"dag_id":"example_branch_labels","from_date":"2099-01-01T00:00:00Z","to_date":"2099-01-02T00:00:00Z"}'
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
  call reprocess-native POST /api/v2/backfills \
    '{"dag_id":"backfill_reprocess_probe","from_date":"2026-11-18T00:00:00Z","to_date":"2026-11-18T00:00:00Z","reprocess_behavior":"completed","run_on_latest_version":false}'
  psql_q "update backfill set completed_at=now(), updated_at=now()
           where dag_id='backfill_reprocess_probe' and completed_at is null" >/dev/null

  psql_q "create or replace function backfill_race_probe() returns trigger language plpgsql as \$\$
begin
  if NEW.dag_id = 'backfill_reprocess_probe'
     and NEW.logical_date = '2026-11-20 00:00:00+00'
     and NEW.run_id <> 'race_sentinel' then
    insert into dag_run (dag_id, run_id, logical_date, run_after, run_type, triggered_by,
                         state, clear_number, created_at, updated_at)
    values (NEW.dag_id, 'race_sentinel', NEW.logical_date, NEW.run_after, 'backfill',
            'BACKFILL', 'queued', 0, now(), now());
  end if;
  return NEW;
end \$\$;
create trigger backfill_race_probe before insert on dag_run
  for each row execute function backfill_race_probe()" >/dev/null
  call reprocess-race-inflight POST /api/v2/backfills \
    '{"dag_id":"backfill_reprocess_probe","from_date":"2026-11-20T00:00:00Z","to_date":"2026-11-20T00:00:00Z","reprocess_behavior":"completed","run_on_latest_version":false}'
  psql_q "drop trigger backfill_race_probe on dag_run;
          drop function backfill_race_probe()" >/dev/null
  psql_q "update backfill set completed_at=now(), updated_at=now()
           where dag_id='backfill_reprocess_probe' and completed_at is null" >/dev/null
  call reprocess-mapped-dry-run POST /api/v2/backfills/dry_run \
    '{"dag_id":"backfill_reprocess_probe","from_date":"2026-11-19T00:00:00Z","to_date":"2026-11-19T00:00:00Z","reprocess_behavior":"completed","run_on_latest_version":false}'
  call reprocess-mapped POST /api/v2/backfills \
    '{"dag_id":"backfill_reprocess_probe","from_date":"2026-11-19T00:00:00Z","to_date":"2026-11-19T00:00:00Z","reprocess_behavior":"completed","run_on_latest_version":false}'
  call reprocess-defaults POST /api/v2/backfills \
    '{"dag_id":"backfill_defaults_probe","from_date":"2026-11-21T00:00:00Z","to_date":"2026-11-21T00:00:00Z","reprocess_behavior":"completed","run_on_latest_version":false}'
  call reprocess-executor POST /api/v2/backfills \
    '{"dag_id":"backfill_executor_probe","from_date":"2026-11-22T00:00:00Z","to_date":"2026-11-22T00:00:00Z","reprocess_behavior":"completed","run_on_latest_version":false}'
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

  # Two concurrent creates for one Dag. The reference counts the active backfills and then inserts
  # with no lock, so both can win; the native create holds a per-Dag advisory lock, so one does.
  # The slow insert keeps the first create uncommitted until the second has checked.
  psql_q "create or replace function backfill_slow_insert() returns trigger language plpgsql as \$\$
begin
  perform pg_sleep(5);
  return NEW;
end \$\$;
create trigger backfill_slow_insert before insert on backfill
  for each row when (NEW.dag_id = 'example_branch_datetime_operator_2')
  execute function backfill_slow_insert()" >/dev/null
  curl -sS -o /tmp/backfills-par1.json -w '%{http_code}' -X POST \
    -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
    -d '{"dag_id":"example_branch_datetime_operator_2","from_date":"2026-11-01T00:00:00Z","to_date":"2026-11-02T00:00:00Z"}' \
    "$BASE/api/v2/backfills" > /tmp/backfills-par1.status &
  par1=$!
  curl -sS -o /tmp/backfills-par2.json -w '%{http_code}' -X POST \
    -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
    -d '{"dag_id":"example_branch_datetime_operator_2","from_date":"2026-11-03T00:00:00Z","to_date":"2026-11-04T00:00:00Z"}' \
    "$BASE/api/v2/backfills" > /tmp/backfills-par2.status &
  par2=$!
  wait "$par1" "$par2"
  par_statuses=$(printf '%s\n' "$(cat /tmp/backfills-par1.status)" "$(cat /tmp/backfills-par2.status)" | sort | tr '\n' ' ' | sed 's/ $//')
  psql_q "drop trigger backfill_slow_insert on backfill;
          drop function backfill_slow_insert()" >/dev/null
  if [ "$MODE" = "--rust" ]; then expected="200 409"; active_expected=1
  else expected="200 200"; active_expected=2; fi
  active=$(psql_q "select count(*) from backfill
                    where dag_id='example_branch_datetime_operator_2' and completed_at is null")
  if [ "$par_statuses" != "$expected" ] || [ "$active" != "$active_expected" ]; then
    echo "parallel backfill creates: got $par_statuses with $active active, expected $expected with $active_expected" >&2
    exit 1
  fi
  if [ "$MODE" = "--rust" ]; then
    grep -q 'There is already a running backfill for dag example_branch_datetime_operator_2' \
      /tmp/backfills-par1.json /tmp/backfills-par2.json || { echo "unexpected 409 body" >&2; exit 1; }
  else
    # Drop the reference's duplicate, so that the counts below compare one winner on both sides.
    dup="(select max(id) from backfill where dag_id='example_branch_datetime_operator_2')"
    psql_q "delete from dag_run where backfill_id = $dup; delete from backfill where id = $dup" >/dev/null
    # Later responses print backfill ids: give the duplicate's one back.
    psql_q "select setval(pg_get_serial_sequence('backfill', 'id'), max(id)) from backfill" >/dev/null
  fi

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
  call asset-or-custom-dry-run POST /api/v2/backfills/dry_run \
    '{"dag_id":"backfill_asset_custom_probe","from_date":"2026-11-02T00:00:00Z","to_date":"2026-11-04T00:00:00Z"}'
  if [ "$MODE" = "--rust" ] && [ "$(wc -l < "$CHILD_LOG" | tr -d ' ')" != "3" ]; then
    echo "AssetOrTimeSchedule custom timetable did not use the child" >&2
    exit 1
  fi
  call asset-and-custom-dry-run POST /api/v2/backfills/dry_run \
    '{"dag_id":"backfill_asset_and_custom_probe","from_date":"2026-11-02T00:00:00Z","to_date":"2026-11-04T00:00:00Z"}'
  if [ "$MODE" = "--rust" ] && [ "$(wc -l < "$CHILD_LOG" | tr -d ' ')" != "4" ]; then
    echo "AssetAndTimeSchedule custom timetable did not use the child" >&2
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
  new_tis=$(psql_q "select count(*) from task_instance where run_id like 'backfill__%'")
  [ "$new_tis" -gt 0 ] || { echo "new backfill runs have no task instances" >&2; exit 1; }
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
  reprocess_tis=$(psql_q "select count(*) from task_instance ti
    where exists (select 1 from dag_run d
                   where d.dag_id = ti.dag_id and d.run_id = ti.run_id
                     and d.backfill_id is not null
                     and d.dag_id in ('example_branch_datetime_operator_3','example_branch_labels'))")
  [ "$reprocess_tis" -gt 0 ] || { echo "reprocessed backfill runs have no task instances" >&2; exit 1; }
  psql_q "select ti.dag_id || '|' || ti.task_id || '|' || ti.region_index || '|' ||
                 coalesce(ti.state, 'null') || '|' || ti.try_number || '|' || ti.max_tries || '|' ||
                 coalesce(ti.priority_weight::text, 'null') || '|' || ti.pool || '|' || ti.queue || '|' ||
                 coalesce(ti.operator, 'null') || '|' || coalesce(ti.working_set::text, 'null') || '|' ||
                 coalesce(v.version_number::text, '0')
          from task_instance ti
          left join dag_version v on v.id = ti.dag_version_id
          where ti.dag_id in ('example_branch_datetime_operator_3','example_branch_labels')
          order by ti.dag_id, ti.task_id, ti.run_id, ti.try_number, ti.working_set nulls last"
  printf '### reprocess-audit\n'
  psql_q "select dag_id || '|' || extra
          from log where event = 'create_backfill'
            and dag_id in ('example_branch_datetime_operator_3','example_branch_labels','backfill_reprocess_probe')
          order by id"
  printf '### reprocess-native-tasks\n'
  psql_q "select ti.task_id || '|' || ti.region_index || '|' ||
                 coalesce(ti.state, 'null') || '|' || ti.try_number || '|' || ti.max_tries || '|' ||
                 coalesce(ti.priority_weight::text, 'null') || '|' || ti.pool || '|' || ti.queue || '|' ||
                 coalesce(ti.operator, 'null') || '|' || coalesce(ti.working_set::text, 'null') || '|' ||
                 coalesce(v.version_number::text, '0')
          from task_instance ti
          left join dag_version v on v.id = ti.dag_version_id
          where ti.dag_id = 'backfill_reprocess_probe' and ti.run_id = 'repro_probe_run'
          order by ti.task_id, ti.run_id, ti.try_number, ti.working_set nulls last"
  printf '### reprocess-defaults-tasks\n'
  psql_q "select ti.task_id || '|' || ti.region_index || '|' ||
                 coalesce(ti.state, 'null') || '|' || ti.try_number || '|' || ti.max_tries || '|' ||
                 coalesce(ti.priority_weight::text, 'null') || '|' || ti.pool || '|' || ti.queue || '|' ||
                 coalesce(ti.operator, 'null') || '|' || coalesce(ti.working_set::text, 'null') || '|' ||
                 coalesce(v.version_number::text, '0')
          from task_instance ti
          left join dag_version v on v.id = ti.dag_version_id
          where ti.dag_id = 'backfill_defaults_probe' and ti.run_id = 'repro_defaults_run'
          order by ti.task_id, ti.try_number, ti.working_set nulls last"
  printf '### reprocess-executor-tasks\n'
  psql_q "select ti.task_id || '|' || ti.region_index || '|' ||
                 coalesce(ti.state, 'null') || '|' || ti.try_number || '|' || ti.max_tries || '|' ||
                 coalesce(ti.priority_weight::text, 'null') || '|' || ti.pool || '|' || ti.queue || '|' ||
                 coalesce(ti.operator, 'null') || '|' || coalesce(ti.working_set::text, 'null') || '|' ||
                 coalesce(v.version_number::text, '0')
          from task_instance ti
          left join dag_version v on v.id = ti.dag_version_id
          where ti.dag_id = 'backfill_executor_probe' and ti.run_id = 'repro_executor_run'
          order by ti.task_id, ti.try_number, ti.working_set nulls last"
  printf '### reprocess-executor-config\n'
  psql_q "select ti.task_id || '|' || coalesce(ti.working_set::text, 'null') || '|' ||
                 encode(ti.executor_config, 'hex')
          from task_instance ti
          where ti.dag_id = 'backfill_executor_probe' and ti.run_id = 'repro_executor_run'
          order by ti.task_id, ti.try_number, ti.working_set nulls last" | .venv/bin/python -c '
import dill, sys
for line in sys.stdin:
    if not line.strip():
        continue
    task_id, working_set, encoded = line.rstrip("\n").split("|", 2)
    value = dill.loads(bytes.fromhex(encoded)) if encoded else None
    print(f"{task_id}|{working_set}|{value!r}")
'
  printf '### reprocess-race\n'
  psql_q "select coalesce(d.run_id, '-') || '|' || coalesce(r.exception_reason, '-') || '|' ||
                 r.logical_date || '|' || r.sort_ordinal
          from backfill_dag_run r
          join backfill b on b.id = r.backfill_id
          left join dag_run d on d.id = r.dag_run_id
          where b.dag_id = 'backfill_reprocess_probe' and r.logical_date = '2026-11-20 00:00:00+00'
          order by r.sort_ordinal"
  psql_q "select count(*) from dag_run
           where dag_id = 'backfill_reprocess_probe' and logical_date = '2026-11-20 00:00:00+00'"
  printf '### reprocess-mapped\n'
  psql_q "select count(*) || '|' || (select count(*) from backfill_dag_run r
                                      join backfill b on b.id = r.backfill_id
                                     where b.dag_id = 'backfill_reprocess_probe'
                                       and r.logical_date = '2026-11-19 00:00:00+00')
          from backfill where dag_id = 'backfill_reprocess_probe'"
  psql_q "select d.state || '|' || (d.backfill_id is not null) || '|' ||
                 coalesce(v.version_number::text, '0') || '|' || d.logical_date
          from dag_run d left join dag_version v on v.id = d.created_dag_version_id
          where d.dag_id = 'backfill_reprocess_probe' and d.run_id = 'repro_mapped_run'"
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
if [ "$MODE" = "--rust" ] && [ -s "$FALLBACK_LOG" ]; then
  fallback_count=$(grep -c '/api/v2/backfills' "$FALLBACK_LOG" || true)
  if [ "$fallback_count" != "2" ]; then
    echo "expected exactly the two unsupported reprocess requests to proxy, got $fallback_count:" >&2
    cat "$FALLBACK_LOG" >&2
    exit 1
  fi
  if grep -q '/api/v2/backfills/dry_run' "$FALLBACK_LOG"; then
    echo "dry-run reprocess proxied instead of answering natively:" >&2
    cat "$FALLBACK_LOG" >&2
    exit 1
  fi
fi
cat /tmp/backfills-create-out.txt
