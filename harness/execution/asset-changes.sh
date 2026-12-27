#!/usr/bin/env bash
# A/B of the asset writes on a successful `PATCH /state` (EX-01) against 3.4.1: asset events,
# alias events, run-queue rows, partition rows and the task partition-key validation.
#
# The same request runs once through the reference Execution API and once through the native
# one, on the same database, with the asset rows seeded by SQL. After each call the asset
# tables are dumped with ids resolved to names, then the fixture is reset for the next call.
set -Eeuo pipefail
trap 'echo "$0: line $LINENO failed: $BASH_COMMAND" >&2' ERR
exec < /dev/null
cd "$(dirname "$0")/../.."

BASE="${1:-http://localhost:8080}"
NATIVE="${2:-http://localhost:18093}"
REST="${3:-$(cat .dev-token)}"
SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
RUN=harness_asset_changes
PARTITIONED_DAG=aggregate_regional_sales

if [ -f .env ]; then set -a; . ./.env; set +a; fi

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
mint() {
  local sub="$1" now exp header payload sig
  now=$(date +%s)
  exp=$((now + 3600))
  header=$(printf '{"alg":"HS512","kid":"not-used","typ":"JWT"}' | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  payload=$(printf '{"sub":"%s","scope":"execution","jti":"%s","iss":"airflow","aud":"urn:airflow.apache.org:task","nbf":%s,"exp":%s,"iat":%s}' \
    "$sub" "$(uuidgen | tr -d '-')" "$now" "$exp" "$now" | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  sig=$(printf '%s.%s' "$header" "$payload" | openssl dgst -sha512 -hmac "$SECRET" -binary | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  printf '%s.%s.%s' "$header" "$payload" "$sig"
}

sh scripts/db-reset.sh >/dev/null
pkill -f "airflow-execution" 2>/dev/null || true
(sh scripts/run-rust-execution.sh > /tmp/asset-changes-execution.log 2>&1 &)
for _ in $(seq 1 30); do
  curl -s -o /dev/null -m 1 "$NATIVE/execution/health" && break
  sleep 1
done
cleanup() {
  pkill -f "airflow-execution" 2>/dev/null || true
  $COMPOSE start airflow-scheduler airflow-worker airflow-dag-processor >/dev/null 2>&1 || true
}
trap cleanup EXIT

curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d "{\"dag_run_id\":\"$RUN\",\"logical_date\":\"2026-11-19T00:00:00Z\"}" \
  "$BASE/api/v2/dags/canary/dagRuns"
for _ in $(seq 1 60); do
  [ "$(psql_q "select count(*) from task_instance where dag_id='canary' and run_id='$RUN' and working_set")" -ge 5 ] && break
  sleep 1
done
# The dag-processor too: its next parse drops the asset references seeded below.
$COMPOSE stop airflow-scheduler airflow-worker airflow-dag-processor >/dev/null
TI=$(psql_q "select id from task_instance where dag_id='canary' and run_id='$RUN' and task_id='bash' and working_set" | tr -d '\r\n')
[ -n "$TI" ] || { echo "fixture task instance not found" >&2; exit 1; }
TOKEN=$(mint "$TI")
ORIGINAL_REGION_ID=$(psql_q "select region_id from task_instance where id = '$TI'" | tr -d '\r\n')
ORIGINAL_REGION_INDEX=$(psql_q "select region_index from task_instance where id = '$TI'" | tr -d '\r\n')

# Asset fixture: two active assets, one alias linked to the first, a name and a URI reference
# consumer, and the seeded partitioned Dag turned into an IdentityMapper consumer of the first
# asset.
seed() {
  psql_q "insert into asset (id, name, uri, \"group\", extra, created_at, updated_at) values
            (990001, 'harness_shared', 's3://harness/shared', 'harness', '{\"k\":\"v\"}', now(), now()),
            (990002, 'harness_second', 's3://harness/second', 'asset', '{}', now(), now()),
            (990004, 'harness_by_name', 's3://harness/by-name', 'asset', '{}', now(), now()),
            (990005, 'harness_by_uri', 's3://harness/by-uri', 'asset', '{}', now(), now());
          insert into asset_alias (id, name, \"group\") values (990003, 'harness_alias', 'asset');
          insert into asset_active (name, uri) values
            ('harness_shared', 's3://harness/shared'), ('harness_second', 's3://harness/second'),
            ('harness_by_name', 's3://harness/by-name'), ('harness_by_uri', 's3://harness/by-uri');
          insert into dag_schedule_asset_reference
            (asset_id, dag_id, allow_producer_teams, allow_global_producers, created_at, updated_at)
            values (990001, 'canary', '[]', true, now(), now()),
                   (990001, '$PARTITIONED_DAG', '[]', true, now(), now());
          insert into dag_schedule_asset_alias_reference (alias_id, dag_id, created_at, updated_at)
            values (990003, 'canary', now(), now());
          insert into dag_schedule_asset_name_reference (name, dag_id, created_at)
            values ('harness_by_name', 'canary', now());
          insert into dag_schedule_asset_uri_reference (uri, dag_id, created_at)
            values ('s3://harness/by-uri', 'canary', now());
          insert into task_outlet_asset_reference
            (asset_id, dag_id, task_id, allow_consumer_teams, allow_global_consumers, created_at, updated_at)
            values (990001, 'canary', 'bash', null, true, now(), now());
          update serialized_dag
             set data = jsonb_set(data::jsonb,
                   '{dag,timetable,__var,default_partition_mapper}',
                   '{\"__type\":\"airflow.partition_mappers.identity.IdentityMapper\",\"__var\":{}}'::jsonb)::json
           where dag_id = '$PARTITIONED_DAG';
          update dag set timetable_partitioned = true, is_paused = false where dag_id = '$PARTITIONED_DAG';
          insert into dynamic_region (id, dag_id, run_id, node_id, family_root_id, path, created_at)
          values ('$REGION_OWN', 'canary', '$RUN', 'bash', '$REGION_OWN', '\\x00'::bytea, now()),
                 ('$REGION_GROUP', 'canary', '$RUN', 'produce', '$REGION_GROUP', '\\x00'::bytea, now())
          on conflict (id) do nothing;" >/dev/null
}

REGION_OWN=22222222-2222-2222-2222-222222222222
REGION_GROUP=33333333-3333-3333-3333-333333333333
SENTINEL_REGION=00000000-0000-0000-0000-000000000000

reset_fixture() {
  psql_q "delete from partitioned_asset_key_log;
          delete from asset_partition_dag_run;
          delete from asset_dag_run_queue;
          delete from dagrun_asset_event;
          delete from asset_alias_asset_event;
          delete from asset_event;
          delete from asset_alias_asset where alias_id = 990003;
          delete from asset where (name like 'harness%' or uri like 's3://harness/%')
            and id not in (990001, 990002, 990004, 990005);
          delete from log where event in ('missing partition key', 'failed to map partition_key', 'partition fan-out exceeded', 'unsupported partition mapper');
          update dag_run set partition_key = null, partition_date = null where dag_id = 'canary' and run_id = '$RUN';
          update task_instance
             set state = 'running', end_date = null, duration = null, next_method = null,
                 next_kwargs = null, retry_reason = null, retry_delay_override = null,
                 rendered_map_index = null, working_set = true, hostname = 'harness',
                 unixname = 'harness', pid = 4242, start_date = '2026-11-19T00:00:00Z',
                 region_id = '$ORIGINAL_REGION_ID', region_index = $ORIGINAL_REGION_INDEX
           where id = '$TI'" >/dev/null
}

dump() {
  psql_q "select 'event', a.name || '|' || a.uri, e.extra::text, coalesce(e.source_task_id, '-'),
                 coalesce(e.source_dag_id, '-'), coalesce(e.source_run_id, '-'),
                 coalesce(e.source_map_index::text, '-'), (e.source_task_instance_id is not null)::text,
                 coalesce(e.partition_key, '-')
            from asset_event e join asset a on a.id = e.asset_id
          union all
          select 'alias_event', al.name, '', '', '', '', '', '', ''
            from asset_alias_asset_event ae join asset_alias al on al.id = ae.alias_id
          union all
          select 'queue', q.target_dag_id, a.name || '|' || a.uri, '', '', '', '', '', ''
            from asset_dag_run_queue q join asset a on a.id = q.asset_id
          union all
          select 'apdr', p.target_dag_id, p.partition_key, coalesce(p.pending_partition_key, '-'),
                 coalesce(p.partition_date::text, '-'), coalesce(p.created_dag_run_id::text, '-'),
                 p.rollup_fingerprint::jsonb::text, '', ''
            from asset_partition_dag_run p
          union all
          select 'key_log', k.target_dag_id, k.target_partition_key, k.source_partition_key,
                 a.name || '|' || a.uri, '', '', '', ''
            from partitioned_asset_key_log k join asset a on a.id = k.asset_id
          union all
          select 'log', event, '', '', '', '', '', '', ''
            from log where event in ('missing partition key', 'failed to map partition_key', 'partition fan-out exceeded', 'unsupported partition mapper')
          union all
          select 'ti', state, coalesce(to_char(end_date, 'YYYY-MM-DD'), '-'), '', '', '', '', '', ''
            from task_instance where id = '$TI'
          order by 1, 2, 3, 4, 5, 6, 7, 8, 9" | sed 's/|/ | /g'
}

consumed() {
  .venv/bin/python -c 'import json,sys; data=json.load(sys.stdin); events=data["dag_run"]["consumed_asset_events"]; [e.__setitem__("timestamp","<v>") for e in events]; print(json.dumps(events, sort_keys=True))'
}
read_consumed() {
  local label="$1" raw="$2" out
  if ! out=$(printf '%s' "$raw" | consumed); then
    echo "cannot read consumed asset events from $label: $raw" >&2
    exit 1
  fi
  printf '%s' "$out"
}

set_partition() {
  local key="$1" date="$2" date_sql=null
  [ -n "$key" ] || return 0
  [ -n "$date" ] && date_sql="'$date'"
  psql_q "update dag_run set partition_key = '$key', partition_date = $date_sql where dag_id = 'canary' and run_id = '$RUN'" >/dev/null
}

set_region() {
  local region="$1" index="$2"
  [ -n "$region" ] || return 0
  psql_q "update task_instance set region_id = '$region', region_index = $index where id = '$TI'" >/dev/null
}

patch() {
  local base="$1" body="$2"
  curl -sS -X PATCH -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d "$body" -w '\n<<%{http_code}>>\n' "$base/execution/task-instances/$TI/state"
}

fail=0
scenario() {
  local label="$1" body="$2" partition_key="${3:-}" partition_date="${4:-}"
  local region="${5:-}" region_index="${6:--1}"
  reset_fixture
  set_partition "$partition_key" "$partition_date"
  set_region "$region" "$region_index"
  local reference native
  reference=$(patch "$BASE" "$body")
  local reference_rows
  reference_rows=$(dump)
  reset_fixture
  set_partition "$partition_key" "$partition_date"
  set_region "$region" "$region_index"
  native=$(patch "$NATIVE" "$body")
  local native_rows
  native_rows=$(dump)
  if [ "$reference" != "$native" ]; then
    echo "MISMATCH $label response:" >&2
    echo "  reference $reference" >&2
    echo "  native    $native" >&2
    fail=1
  fi
  if [ "$reference_rows" != "$native_rows" ]; then
    echo "MISMATCH $label rows:" >&2
    diff <(printf '%s\n' "$reference_rows") <(printf '%s\n' "$native_rows") >&2 || true
    fail=1
  fi
}

seed
END='"end_date":"2026-11-19T12:00:00Z"'
OUTLET='{"name":"harness_shared","uri":"s3://harness/shared","type":"Asset"}'
KEY='{"name":"harness_shared","uri":"s3://harness/shared"}'

scenario "plain outlet" "{\"state\":\"success\",$END,\"task_outlets\":[$OUTLET],\"outlet_events\":[]}"
scenario "outlet event extra" "{\"state\":\"success\",$END,\"task_outlets\":[$OUTLET],\"outlet_events\":[{\"dest_asset_key\":$KEY,\"extra\":{\"n\":1}}]}"
scenario "name and uri refs" "{\"state\":\"success\",$END,\"task_outlets\":[{\"name\":\"harness_by_name\",\"type\":\"AssetNameRef\"},{\"uri\":\"s3://harness/by-uri\",\"type\":\"AssetUriRef\"}],\"outlet_events\":[]}"
scenario "alias outlet" "{\"state\":\"success\",$END,\"task_outlets\":[{\"name\":\"harness_alias\",\"type\":\"AssetAlias\"}],\"outlet_events\":[{\"dest_asset_key\":$KEY,\"extra\":{\"a\":1},\"source_alias_name\":\"harness_alias\"}]}"
scenario "partition key" "{\"state\":\"success\",$END,\"task_outlets\":[$OUTLET],\"outlet_events\":[{\"dest_asset_key\":$KEY,\"extra\":{},\"partition_key\":\"2026-01-02\"}]}" "2026-01-02" "2026-01-02T00:00:00Z"
scenario "other emission key" "{\"state\":\"success\",$END,\"task_outlets\":[$OUTLET],\"outlet_events\":[{\"dest_asset_key\":$KEY,\"extra\":{},\"partition_key\":\"2026-01-05\"}]}" "2026-01-02" "2026-01-02T00:00:00Z"
scenario "partitioned without key" "{\"state\":\"success\",$END,\"task_outlets\":[$OUTLET],\"outlet_events\":[]}"
scenario "map index of a mapped task" "{\"state\":\"success\",$END,\"task_outlets\":[$OUTLET],\"outlet_events\":[]}" "" "" "$SENTINEL_REGION" 3
scenario "map index of a task in its own expansion" "{\"state\":\"success\",$END,\"task_outlets\":[$OUTLET],\"outlet_events\":[]}" "" "" "$REGION_OWN" 5
scenario "map index of a task in a mapped group" "{\"state\":\"success\",$END,\"task_outlets\":[$OUTLET],\"outlet_events\":[]}" "" "" "$REGION_GROUP" 7
scenario "two outlet assets" "{\"state\":\"success\",$END,\"task_outlets\":[$OUTLET,{\"name\":\"harness_by_name\",\"type\":\"AssetNameRef\"}],\"outlet_events\":[]}"
scenario "two emissions of one asset" "{\"state\":\"success\",$END,\"task_outlets\":[$OUTLET],\"outlet_events\":[{\"dest_asset_key\":$KEY,\"extra\":{\"n\":1}},{\"dest_asset_key\":$KEY,\"extra\":{\"n\":2}}]}"
scenario "empty partition key" "{\"state\":\"success\",$END,\"task_outlets\":[$OUTLET],\"outlet_events\":[{\"dest_asset_key\":$KEY,\"extra\":{},\"partition_key\":\" \"}]}"
scenario "long partition key" "{\"state\":\"success\",$END,\"task_outlets\":[$OUTLET],\"outlet_events\":[{\"dest_asset_key\":$KEY,\"extra\":{},\"partition_key\":\"$(printf 'a%.0s' $(seq 1 251))\"}]}"

# A partition-mapped consumer without a serialized Dag makes the registration fail: 3.4.1
# rolls back and marks the TI FAILED instead of answering 500 (`routes/task_instances.py:692-710`).
psql_q "insert into dag
        select (jsonb_populate_record(null::dag, to_jsonb(d) || '{\"dag_id\":\"harness_no_serialized\"}')).*
          from dag d where d.dag_id = '$PARTITIONED_DAG';
        insert into dag_schedule_asset_reference
          (asset_id, dag_id, allow_producer_teams, allow_global_producers, created_at, updated_at)
        values (990001, 'harness_no_serialized', '[]', true, now(), now());" >/dev/null
scenario "failed registration" "{\"state\":\"success\",$END,\"task_outlets\":[$OUTLET],\"outlet_events\":[{\"dest_asset_key\":$KEY,\"extra\":{},\"partition_key\":\"2026-01-02\"}]}" "2026-01-02" "2026-01-02T00:00:00Z"
psql_q "delete from dag_schedule_asset_reference where dag_id = 'harness_no_serialized';
        delete from dag where dag_id = 'harness_no_serialized';" >/dev/null

# A failed asset registration (a partition-mapped consumer without a serialized Dag) rolls back
# and marks the TI FAILED in both, instead of answering 500 (`routes/task_instances.py:692-710`).
psql_q "insert into dag
          select (jsonb_populate_record(null::dag, to_jsonb(d) || '{\"dag_id\":\"harness_no_serialized\"}')).*
            from dag d where d.dag_id = '$PARTITIONED_DAG';
        insert into dag_schedule_asset_reference
          (asset_id, dag_id, allow_producer_teams, allow_global_producers, created_at, updated_at)
        values (990001, 'harness_no_serialized', '[]', true, now(), now())" >/dev/null
reset_fixture
set_partition "2026-01-02" "2026-01-02T00:00:00Z"
failed_reference=$(patch "$BASE" "{\"state\":\"success\",$END,\"task_outlets\":[$OUTLET],\"outlet_events\":[]}")
failed_reference_rows=$(dump)
reset_fixture
set_partition "2026-01-02" "2026-01-02T00:00:00Z"
failed_native=$(patch "$NATIVE" "{\"state\":\"success\",$END,\"task_outlets\":[$OUTLET],\"outlet_events\":[]}")
failed_native_rows=$(dump)
if [ "$failed_reference" != "$failed_native" ] || [ "$failed_reference_rows" != "$failed_native_rows" ]; then
  echo "MISMATCH failed registration: reference [$failed_reference] native [$failed_native]" >&2
  diff <(printf '%s\n' "$failed_reference_rows") <(printf '%s\n' "$failed_native_rows") >&2 || true
  fail=1
fi
psql_q "delete from dag_schedule_asset_reference where dag_id = 'harness_no_serialized';
        delete from dag where dag_id = 'harness_no_serialized'" >/dev/null

# Duplicate success: the state is already success, so both answer 200 and write no event.
reset_fixture
psql_q "update task_instance set state = 'success' where id = '$TI'" >/dev/null
dup_reference=$(patch "$BASE" "{\"state\":\"success\",$END,\"task_outlets\":[$OUTLET],\"outlet_events\":[]}")
dup_reference_rows=$(dump)
reset_fixture
psql_q "update task_instance set state = 'success' where id = '$TI'" >/dev/null
dup_native=$(patch "$NATIVE" "{\"state\":\"success\",$END,\"task_outlets\":[$OUTLET],\"outlet_events\":[]}")
dup_native_rows=$(dump)
if [ "$dup_reference" != "$dup_native" ] || [ "$dup_reference_rows" != "$dup_native_rows" ]; then
  echo "MISMATCH duplicate success: reference [$dup_reference] native [$dup_native]" >&2
  fail=1
fi

# Consumed asset events in the run context: link the alias event to the run, then read /run.
reset_fixture
patch "$BASE" "{\"state\":\"success\",$END,\"task_outlets\":[{\"name\":\"harness_alias\",\"type\":\"AssetAlias\"}],\"outlet_events\":[{\"dest_asset_key\":$KEY,\"extra\":{\"c\":2},\"source_alias_name\":\"harness_alias\"}]}" >/dev/null
psql_q "insert into dagrun_asset_event (dag_run_id, event_id)
        select dr.id, e.id from dag_run dr, asset_event e
         where dr.dag_id = 'canary' and dr.run_id = '$RUN'" >/dev/null
psql_q "update task_instance set state = 'queued', hostname = null, pid = null where id = '$TI'" >/dev/null
consumed_reference=$(read_consumed reference "$(curl -sS -X PATCH -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"state":"running","hostname":"harness","unixname":"harness","pid":4242,"start_date":"2026-11-19T00:00:00Z"}' \
  "$BASE/execution/task-instances/$TI/run")")
reset_fixture
patch "$NATIVE" "{\"state\":\"success\",$END,\"task_outlets\":[{\"name\":\"harness_alias\",\"type\":\"AssetAlias\"}],\"outlet_events\":[{\"dest_asset_key\":$KEY,\"extra\":{\"c\":2},\"source_alias_name\":\"harness_alias\"}]}" >/dev/null
psql_q "insert into dagrun_asset_event (dag_run_id, event_id)
        select dr.id, e.id from dag_run dr, asset_event e
         where dr.dag_id = 'canary' and dr.run_id = '$RUN'" >/dev/null
psql_q "update task_instance set state = 'queued', hostname = null, pid = null where id = '$TI'" >/dev/null
consumed_native=$(read_consumed native "$(curl -sS -X PATCH -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"state":"running","hostname":"harness","unixname":"harness","pid":4242,"start_date":"2026-11-19T00:00:00Z"}' \
  "$NATIVE/execution/task-instances/$TI/run")")
if [ "$consumed_reference" != "$consumed_native" ]; then
  echo "MISMATCH consumed asset events:" >&2
  echo "  reference $consumed_reference" >&2
  echo "  native    $consumed_native" >&2
  fail=1
fi

# --- Partition mappers of the event path -------------------------------------
# Every built-in mapper of 3.4.1 maps the event through airflow-assets/src/mappers.rs. The
# partitioned Dag's serialized timetable is rewritten for each case; the reference and the
# native API read the same row, so the A/B covers the whole `_queue_partitioned_dags` write.
# The values are exactly `encode_partition_mapper(...)` of 3.4.1 (every field the reference
# deserializer requires, not just the ones the port defaults).
IDENTITY_MAPPER='{"__type":"airflow.partition_mappers.identity.IdentityMapper","__var":{}}'
FANOUT_MAPPER='{"__type":"airflow.partition_mappers.temporal.FanOutMapper","__var":{"upstream_mapper":{"__type":"airflow.partition_mappers.temporal.StartOfWeekMapper","__var":{"timezone":"UTC","input_format":"%Y-%m-%dT%H:%M:%S","output_format":"%Y-%m-%d (W%V)"}},"window":{"__type":"airflow.partition_mappers.window.WeekWindow","__var":{"direction":"forward"}},"downstream_mapper":{"__type":"airflow.partition_mappers.temporal.StartOfDayMapper","__var":{"timezone":"UTC","input_format":"%Y-%m-%dT%H:%M:%S","output_format":"%Y-%m-%d"}}}}'
CAPPED_MAPPER='{"__type":"airflow.partition_mappers.temporal.FanOutMapper","__var":{"upstream_mapper":{"__type":"airflow.partition_mappers.temporal.StartOfWeekMapper","__var":{"timezone":"UTC","input_format":"%Y-%m-%dT%H:%M:%S","output_format":"%Y-%m-%d (W%V)"}},"window":{"__type":"airflow.partition_mappers.window.WeekWindow","__var":{"direction":"forward"}},"downstream_mapper":{"__type":"airflow.partition_mappers.temporal.StartOfDayMapper","__var":{"timezone":"UTC","input_format":"%Y-%m-%dT%H:%M:%S","output_format":"%Y-%m-%d"}},"max_downstream_keys":3}}'
ROLLUP_MAPPER='{"__type":"airflow.partition_mappers.base.RollupMapper","__var":{"upstream_mapper":{"__type":"airflow.partition_mappers.temporal.StartOfDayMapper","__var":{"timezone":"UTC","input_format":"%Y-%m-%dT%H:%M:%S","output_format":"%Y-%m-%d"}},"window":{"__type":"airflow.partition_mappers.window.DayWindow","__var":{"direction":"forward"}},"wait_policy":{"__type":"airflow.partition_mappers.wait_policy.WaitForAll","__var":{}}}}'
PRODUCT_MAPPER='{"__type":"airflow.partition_mappers.product.ProductMapper","__var":{"delimiter":"|","mappers":[{"__type":"airflow.partition_mappers.identity.IdentityMapper","__var":{}},{"__type":"airflow.partition_mappers.temporal.StartOfDayMapper","__var":{"timezone":"UTC","input_format":"%Y-%m-%dT%H:%M:%S","output_format":"%Y-%m-%d"}}]}}'
CHAIN_MAPPER='{"__type":"airflow.partition_mappers.chain.ChainMapper","__var":{"mappers":[{"__type":"airflow.partition_mappers.temporal.StartOfDayMapper","__var":{"timezone":"UTC","input_format":"%Y-%m-%dT%H:%M:%S","output_format":"%Y-%m-%d"}},{"__type":"airflow.partition_mappers.temporal.StartOfMonthMapper","__var":{"timezone":"UTC","input_format":"%Y-%m-%d","output_format":"%Y-%m"}}]}}'
ALLOWED_MAPPER='{"__type":"airflow.partition_mappers.allowed_key.AllowedKeyMapper","__var":{"allowed_keys":["us","eu"]}}'
# 3.4.1 maps this one (%b is a valid strftime directive); the port records the event, queues
# the other consumers and leaves one `unsupported partition mapper` row instead.
DIRECTIVE_MAPPER='{"__type":"airflow.partition_mappers.temporal.StartOfDayMapper","__var":{"timezone":"UTC","input_format":"%Y-%m-%dT%H:%M:%S","output_format":"%Y-%b-%d"}}'
DAY_MAPPER='{"__type":"airflow.partition_mappers.temporal.StartOfDayMapper","__var":{"timezone":"UTC","input_format":"%Y-%m-%dT%H:%M:%S","output_format":"%Y-%m-%d"}}'

set_mapper() {
  local dag="$1" mapper="$2" batch="$3"
  psql_q "update serialized_dag
             set data = jsonb_set(jsonb_set(data::jsonb,
                   '{dag,timetable,__var,default_partition_mapper}', \$json\$$mapper\$json\$::jsonb),
                   '{dag,timetable,__var,batch_asset_events}', '$batch'::jsonb)::json
           where dag_id = '$dag'" >/dev/null
}

scenario_mapped() {
  local label="$1" mapper="$2" batch="$3" body="$4" key="${5:-}" date="${6:-}"
  set_mapper "$PARTITIONED_DAG" "$mapper" "$batch"
  scenario "$label" "$body" "$key" "$date"
}

PLAIN_BODY="{\"state\":\"success\",$END,\"task_outlets\":[$OUTLET],\"outlet_events\":[]}"
scenario_mapped "mapper fan-out" "$FANOUT_MAPPER" true "$PLAIN_BODY" "2026-01-05T00:00:00" "2026-01-05T00:00:00Z"
scenario_mapped "mapper rollup" "$ROLLUP_MAPPER" true "$PLAIN_BODY" "2026-01-05T03:00:00" "2026-01-05T00:00:00Z"
scenario_mapped "mapper product" "$PRODUCT_MAPPER" false "$PLAIN_BODY" "us|2026-01-05T03:00:00" "2026-01-05T00:00:00Z"
scenario_mapped "mapper chain" "$CHAIN_MAPPER" false "$PLAIN_BODY" "2026-01-05T03:00:00" "2026-01-05T00:00:00Z"
scenario_mapped "mapper above the cap" "$CAPPED_MAPPER" true "$PLAIN_BODY" "2026-01-05T00:00:00" "2026-01-05T00:00:00Z"
scenario_mapped "mapper bad key" "$ALLOWED_MAPPER" true "$PLAIN_BODY" "br" ""
scenario_mapped "mapper carries partition_date" "$IDENTITY_MAPPER" false "$PLAIN_BODY" "2026-01-05" "2026-01-05T00:00:00Z"
scenario_mapped "mapper derives partition_date" "$DAY_MAPPER" false "$PLAIN_BODY" "2026-01-05T03:00:00" "2026-01-05T00:00:00Z"

# Unsupported mapper next to a good consumer: 3.4.1 queues both Dags; the port records the
# event, queues the good one and logs the unsupported one, so the two dumps differ exactly by
# the reference's rows of the cloned Dag and the port's log row.
clone_partitioned() {
  local dag="$1"
  psql_q "insert into dag
            select (jsonb_populate_record(null::dag, to_jsonb(d) || '{\"dag_id\":\"$dag\"}')).*
              from dag d where d.dag_id = '$PARTITIONED_DAG';
          insert into dag_version (id, version_number, dag_id, bundle_name, created_at, last_updated)
            values (gen_random_uuid(), 1, '$dag', 'dags-folder', now(), now());
          insert into serialized_dag (id, dag_id, data, created_at, last_updated, dag_hash, dag_version_id)
            select gen_random_uuid(), '$dag',
                   jsonb_set(data::jsonb, '{dag,dag_id}', to_jsonb('$dag'::text))::json,
                   now(), now(), dag_hash,
                   (select id from dag_version where dag_id = '$dag')
              from serialized_dag where dag_id = '$PARTITIONED_DAG';
          insert into dag_schedule_asset_reference
            (asset_id, dag_id, allow_producer_teams, allow_global_producers, created_at, updated_at)
            values (990001, '$dag', '[]', true, now(), now());" >/dev/null
}
drop_cloned_partitioned() {
  local dag="$1"
  psql_q "delete from dag_schedule_asset_reference where dag_id = '$dag';
          delete from serialized_dag where dag_id = '$dag';
          delete from dag_version where dag_id = '$dag';
          delete from dag where dag_id = '$dag';" >/dev/null
}

set_mapper "$PARTITIONED_DAG" "$IDENTITY_MAPPER" false
clone_partitioned harness_unsupported
set_mapper harness_unsupported "$DIRECTIVE_MAPPER" false
reset_fixture
set_partition "2026-01-05T00:00:00" "2026-01-05T00:00:00Z"
unsupported_reference=$(patch "$BASE" "$PLAIN_BODY")
unsupported_reference_rows=$(dump)
reset_fixture
set_partition "2026-01-05T00:00:00" "2026-01-05T00:00:00Z"
unsupported_native=$(patch "$NATIVE" "$PLAIN_BODY")
unsupported_native_rows=$(dump)
drop_cloned_partitioned harness_unsupported
if [ "$unsupported_reference" != "$unsupported_native" ]; then
  echo "MISMATCH unsupported mapper response:" >&2
  echo "  reference $unsupported_reference" >&2
  echo "  native    $unsupported_native" >&2
  fail=1
fi
if [ "$(printf '%s\n' "$unsupported_reference_rows" | grep -v harness_unsupported || true)" != \
     "$(printf '%s\n' "$unsupported_native_rows" | grep -v 'unsupported partition mapper' || true)" ]; then
  echo "MISMATCH unsupported mapper rows (outside the documented gap):" >&2
  diff <(printf '%s\n' "$unsupported_reference_rows" | grep -v harness_unsupported || true) \
       <(printf '%s\n' "$unsupported_native_rows" | grep -v 'unsupported partition mapper' || true) >&2 || true
  fail=1
fi
if ! printf '%s\n' "$unsupported_native_rows" | grep -q 'unsupported partition mapper'; then
  echo "MISMATCH unsupported mapper: the port wrote no log row" >&2
  fail=1
fi
set_mapper "$PARTITIONED_DAG" "$IDENTITY_MAPPER" false

# DagRun reads answer [] even with consumed events in the database: 3.4.1's
# `safe_extract_from_orm` never lazy-loads the association (`routes/dag_runs.py:67-83`,
# `datamodels/taskinstance.py:420-447`).
read_run() {
  local base="$1"
  curl -sS -H "Authorization: Bearer $TOKEN" "$base/execution/dag-runs/canary/$RUN" \
    | .venv/bin/python -c 'import json,sys; d=json.load(sys.stdin); [e.__setitem__("timestamp","<v>") for e in d["consumed_asset_events"]]; print(json.dumps(d, sort_keys=True))'
}
compare_runs() {
  local label="$1" reference native
  reference=$(read_run "$BASE")
  native=$(read_run "$NATIVE")
  if [ "$reference" != "$native" ]; then
    echo "MISMATCH $label dag run:" >&2
    echo "  reference $reference" >&2
    echo "  native    $native" >&2
    fail=1
  fi
}
reset_fixture
psql_q "insert into asset_event (asset_id, extra, \"timestamp\")
        select id, '{}'::json, now() from asset where name = 'harness_shared'" >/dev/null
psql_q "insert into dagrun_asset_event (dag_run_id, event_id)
        select dr.id, e.id from dag_run dr, asset_event e
         where dr.dag_id = 'canary' and dr.run_id = '$RUN'" >/dev/null
compare_runs "with consumed events"
# No event row: the empty list comes from the row, without a second query.
psql_q "delete from dagrun_asset_event" >/dev/null
compare_runs "without consumed events"

# A removed reference hides the consumer on both sides, and the comparisons above match on nothing.
refs=$(psql_q "select count(*) from dag_schedule_asset_reference where asset_id = 990001")
[ "$refs" = 2 ] || { echo "the seeded asset references changed during the run (990001: $refs, want 2)" >&2; exit 1; }

[ "$fail" = "0" ] && echo "ASSET CHANGES MATCH"
exit "$fail"
