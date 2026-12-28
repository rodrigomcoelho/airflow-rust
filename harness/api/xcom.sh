#!/usr/bin/env bash
# `GET .../xcomEntries/{key}`: the raw value, the SDK stringifier's rendered value, the
# deserialize/stringify matrix, query validation, region fields and the scope resolution.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
psql_stdin() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -v ON_ERROR_STOP=1; }
BASE="http://localhost:8080"
FALLBACK_LOG=/tmp/xcom-fallback.log
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/xcom-front.log 2>&1 &)
  for _ in $(seq 1 60); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 1
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
  BASE="http://localhost:18080"
fi
cleanup() { kill_own target/debug/run-original-stack; }
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
psql_q "update dag set is_paused = false where dag_id = 'canary'" >/dev/null
REST="$(cat .dev-token)"
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"xcom_1","logical_date":"2026-11-19T00:00:00Z"}' \
  "$BASE/api/v2/dags/canary/dagRuns"
# The task runner deletes the XCom keys present when a task starts, so seed the TIs only once the
# run has finished; otherwise a task starting mid-probe clears the seeded rows.
state=""
for _ in $(seq 1 60); do
  state=$(psql_q "select coalesce(state, '-') from dag_run where dag_id='canary' and run_id='xcom_1'")
  case "$state" in success|failed) break ;; esac
  sleep 2
done
case "$state" in
  success|failed) ;;
  *) echo "the canary run did not finish: $state" >&2; exit 1 ;;
esac
psql_q "update dag_run set logical_date='2026-11-19T00:00:00Z',
               run_after='2026-11-19T00:00:00.000001Z' where run_id='xcom_1'" >/dev/null
psql_q "insert into xcom_v2 (id, task_instance_id, key, value, \"timestamp\", dag_result)
        select gen_random_uuid(), id, 'plain', '42'::jsonb, '2026-11-19T00:00:01.5Z', false
          from task_instance where run_id='xcom_1' and task_id='produce' and working_set" >/dev/null
psql_q "insert into xcom_v2 (id, task_instance_id, key, value, \"timestamp\", dag_result)
        select gen_random_uuid(), id, 'serde',
               '{\"__classname__\": \"builtins.int\", \"__version__\": 1, \"__data__\": 7}'::jsonb,
               '2026-11-19T00:00:02Z', false
          from task_instance where run_id='xcom_1' and task_id='produce' and working_set" >/dev/null

psql_stdin >/dev/null <<'SQL'
insert into xcom_v2 (id, task_instance_id, key, value, "timestamp", dag_result)
select gen_random_uuid(), ti.id, v.key, v.value, '2026-11-19T00:00:03Z'::timestamptz, false
from task_instance ti,
  (values
    ('obj', $j${"a": 1, "b": ["x", true, null, 2.5]}$j$::jsonb),
    ('arr', $j$[1, "two", 3.0, {"k": false}]$j$::jsonb),
    ('smallfloat', '0.00001'::jsonb),
    ('scalarfloat', '3.0'::jsonb),
    ('booltrue', 'true'::jsonb),
    ('nullval', 'null'::jsonb),
    ('sqlnull', null::jsonb),
    ('numstr', to_jsonb('42'::text)),
    ('plainstr', to_jsonb('just a plain string'::text)),
    ('strjson', to_jsonb($j${"__classname__": "airflow.sdk.definitions.asset.AssetAlias", "__version__": 0, "__data__": {"name": "x", "group": "asset"}}$j$::text)),
    ('tuplestr', to_jsonb($j${"__classname__": "builtins.tuple", "__version__": 1, "__data__": [1, 2, 3]}$j$::text)),
    ('objasset', $j${"__classname__": "airflow.sdk.definitions.asset.AssetAlias", "__version__": 0, "__data__": {"name": "x", "group": "asset"}}$j$::jsonb),
    ('tupleobj', $j${"__classname__": "builtins.tuple", "__version__": 1, "__data__": [1, 2, 3]}$j$::jsonb),
    ('oldtuple', $j${"__type": "builtins.tuple", "__var": [1, 2, 3]}$j$::jsonb),
    ('olddict', $j${"__type": "dict", "__var": {"a": 1, "b": "x"}}$j$::jsonb),
    ('oldset', $j${"__type": "builtins.set", "__var": ["a", "b"]}$j$::jsonb),
    ('unusual', $j${"__classname__": "unusual_prefix_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa_my_dag.MyModel", "__version__": 1, "__data__": {"name": "alice", "age": 30, "active": true}}$j$::jsonb),
    ('nested', $j${"__classname__": "test.Outer", "__version__": 1, "__data__": {"inner": {"__classname__": "builtins.tuple", "__version__": 1, "__data__": [1, 2]}}}$j$::jsonb),
    ('missingdata', $j${"__classname__": "airflow.sdk.definitions.asset.Thing", "__version__": 0}$j$::jsonb),
    ('missinggeneric', $j${"__classname__": "mymod.Missing", "__version__": 2}$j$::jsonb),
    ('assetnested', $j${"__classname__": "airflow.sdk.definitions.asset.Thing", "__version__": 0, "__data__": {"name": "x", "pair": {"__classname__": "builtins.tuple", "__version__": 1, "__data__": ["a"]}, "tags": {"__classname__": "builtins.set", "__version__": 1, "__data__": ["a"]}, "items": [1, "a", {"k": "v"}]}}$j$::jsonb),
    ('objpath', $j${"__classname__": "airflow.sdk.io.path.ObjectStoragePath", "__version__": 1, "__data__": {"path": "s3://conn@bucket/key", "conn_id": "conn", "kwargs": {"key": "k", "token": "t"}}}$j$::jsonb),
    ('objuri', $j${"__classname__": "airflow.sdk.io.path.ObjectStoragePath", "__version__": 1, "__data__": {"uri": "s3://b", "options": {"token": "t"}}}$j$::jsonb),
    ('objnone', $j${"__classname__": "airflow.sdk.io.path.ObjectStoragePath", "__version__": 1, "__data__": {"conn_id": "conn", "kwargs": {"anon": false}}}$j$::jsonb),
    ('objnondict', $j${"__classname__": "airflow.sdk.io.path.ObjectStoragePath", "__version__": 1, "__data__": "s3://b"}$j$::jsonb)
  ) as v(key, value)
where ti.dag_id='canary' and ti.run_id='xcom_1' and ti.task_id='produce' and ti.working_set;

insert into dynamic_region
  (id, dag_id, run_id, node_id, parent_region_id, parent_region_index,
   forked_from_region_id, family_root_id, path, resumes_from_index, slot_key, created_at)
values
  ('11111111-1111-4111-8111-111111111111', 'canary', 'xcom_1', 'consume', null, null,
   null, '11111111-1111-4111-8111-111111111111', '\x'::bytea, 0, null, '2026-11-19T00:00:00Z'),
  ('22222222-2222-4222-8222-222222222222', 'canary', 'xcom_1', 'loop', null, null,
   null, '22222222-2222-4222-8222-222222222222', '\x'::bytea, 0, null, '2026-11-19T00:00:00Z');

insert into task_instance
  (id, task_id, dag_id, run_id, region_index, region_id, state, try_number, max_tries,
   working_set, pool, pool_slots, dag_version_id, task_display_name)
select 'aaaaaaaa-0000-4000-8000-000000000001', 'consume', 'canary', 'xcom_1', 3,
       '11111111-1111-4111-8111-111111111111', 'success', 1, 0, true, 'default_pool', 1,
       dag_version_id, task_display_name
  from task_instance
 where dag_id='canary' and run_id='xcom_1' and task_id='consume' and working_set limit 1;
insert into task_instance
  (id, task_id, dag_id, run_id, region_index, region_id, state, try_number, max_tries,
   working_set, pool, pool_slots, dag_version_id, task_display_name)
select 'aaaaaaaa-0000-4000-8000-000000000002', 'deferrable', 'canary', 'xcom_1', 5,
       '22222222-2222-4222-8222-222222222222', 'success', 1, 0, true, 'default_pool', 1,
       dag_version_id, task_display_name
  from task_instance
 where dag_id='canary' and run_id='xcom_1' and task_id='deferrable' and working_set limit 1;

insert into xcom_v2 (id, task_instance_id, key, value, "timestamp", dag_result)
values
  (gen_random_uuid(), 'aaaaaaaa-0000-4000-8000-000000000001', 'regional',
   '"regional-value"'::jsonb, '2026-11-19T00:00:04Z', false),
  (gen_random_uuid(), 'aaaaaaaa-0000-4000-8000-000000000002', 'loopregional',
   '{"x": 1}'::jsonb, '2026-11-19T00:00:05Z', false);
SQL

# Pre-3.4 rows of `produce`: one only in xcom_v1, one hidden by xcom_v2, and three to write to.
psql_stdin >/dev/null <<'SQL'
insert into legacy_task_data_owner (dag_id, task_id, run_id, map_index, task_instance_id)
select dag_id, task_id, run_id, -1, id from task_instance
 where dag_id='canary' and run_id='xcom_1' and task_id='produce' and working_set;
insert into xcom_v1 (dag_run_id, dag_id, run_id, task_id, map_index, key, value, "timestamp", dag_result, mapped_length)
select r.id, 'canary', 'xcom_1', 'produce', -1, v.key, v.value, '2026-11-19T00:00:06Z'::timestamptz, false, v.length
from dag_run r,
  (values ('old', '{"v": 1}'::jsonb, 3), ('plain', '"hidden"'::jsonb, null),
          ('oldpatch', '1'::jsonb, 2), ('olddelete', '2'::jsonb, null),
          ('both', '"legacy"'::jsonb, null)) as v(key, value, length)
where r.dag_id='canary' and r.run_id='xcom_1';
insert into xcom_v2 (id, task_instance_id, key, value, "timestamp", dag_result)
select gen_random_uuid(), id, 'both', '"new"'::jsonb, '2026-11-19T00:00:07Z', false
  from task_instance where dag_id='canary' and run_id='xcom_1' and task_id='produce' and working_set;
SQL

send() {
  printf '### %s %s %s\n' "$1" "$2" "${3:-}"
  curl -sS -o /tmp/xcom-body.json -w 'status=%{http_code}\n' -X "$1" \
    -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' ${3:+-d "$3"} "$BASE$2"
  sed -E 's/20[0-9]{2}-[0-9]{2}-[0-9]{2}T[^"]+/<t>/g' /tmp/xcom-body.json
  echo
}

hit() {
  printf '### %s\n' "$1"
  curl -sS -o /tmp/xcom-body.json -w 'status=%{http_code}\n' \
    -H "Authorization: Bearer $REST" "$BASE$1"
  sed -E 's/20[0-9]{2}-[0-9]{2}-[0-9]{2}T[^"]+/<t>/g' /tmp/xcom-body.json
  echo
}

DETAIL='/api/v2/dags/canary/dagRuns/xcom_1/taskInstances/produce/xcomEntries'
CONSUME='/api/v2/dags/canary/dagRuns/xcom_1/taskInstances/consume/xcomEntries'
DEFERRABLE='/api/v2/dags/canary/dagRuns/xcom_1/taskInstances/deferrable/xcomEntries'
REGION='11111111-1111-4111-8111-111111111111'
LOOP_REGION='22222222-2222-4222-8222-222222222222'

{
  for key in plain serde obj arr strjson objasset tupleobj tuplestr plainstr numstr \
             oldtuple olddict oldset unusual nested missingdata missinggeneric assetnested \
             objpath objuri objnone objnondict scalarfloat booltrue nullval sqlnull; do
    hit "$DETAIL/$key"
    hit "$DETAIL/$key?deserialize=true"
    hit "$DETAIL/$key?stringify=true"
    hit "$DETAIL/$key?deserialize=true&stringify=true"
  done
  # Python float repr, in the string a client sees.
  hit "$DETAIL/smallfloat?deserialize=false&stringify=true"
  hit "$DETAIL/smallfloat?deserialize=true&stringify=true"

  hit "$DETAIL/nope"
  hit "$DETAIL/plain?map_index=-1"
  hit "$DETAIL/plain?map_index=0"
  hit "$DETAIL/plain?map_index=-2"
  hit "$DETAIL/plain?map_index=x"
  hit "$DETAIL/plain?deserialize=bogus"
  hit "$DETAIL/plain?stringify=bogus"
  hit "$DETAIL/plain?map_index=x&deserialize=bogus&stringify=bogus"
  hit "$DETAIL/plain?region_index=3&deserialize=bogus"
  hit "$DETAIL/plain?map_index=-2&deserialize=bogus"
  hit "$DETAIL/plain?map_index=x&deserialize=bogus"
  hit "$DETAIL/plain?map_index=3&deserialize=bogus"
  hit "$DETAIL/serde?deserialize=false&deserialize=true"
  hit "$DETAIL/serde?deserialize=true&deserialize=false"
  hit "$DETAIL/plain?stringify=false&stringify=true"
  hit "$DETAIL/plain?stringify=true&stringify=false"
  hit "$DETAIL/plain?deserialize"
  hit "$DETAIL/plain?stringify"
  hit "$DETAIL/objasset?deserialize=YES&stringify=Off"
  hit "$DETAIL/objasset?deserialize=1&stringify=0"
  hit "$DETAIL/objasset?deserialize=%74rue"
  hit "$DETAIL/plain?region_index=3"
  hit "$DETAIL/plain?region_id=not-a-uuid&region_index=-2"

  hit "$CONSUME/regional?region_id=$REGION&region_index=3"
  hit "$CONSUME/regional?region_id=$REGION&region_index=3&deserialize=false&stringify=true"
  hit "$CONSUME/regional?region_id=$REGION"
  hit "$CONSUME/regional?region_id=$REGION&region_index=3&map_index=0"
  hit "$CONSUME/regional?map_index=3"
  hit "$CONSUME/regional?map_index=3&deserialize=bogus"
  hit "$DEFERRABLE/loopregional?region_id=$LOOP_REGION&region_index=5"
  hit "$DEFERRABLE/loopregional?region_id=$LOOP_REGION&region_index=5&map_index=-1"
  hit "$DEFERRABLE/loopregional?region_id=$LOOP_REGION&region_index=5&map_index=1"
  for key in old plain oldpatch olddelete both; do
    hit "$DETAIL/$key"
  done
  hit "$DETAIL?limit=100"
  send POST "$DETAIL" '{"key":"old","value":9}'
  send PATCH "$DETAIL/oldpatch" '{"value":{"patched":true}}'
  send PATCH "$DETAIL/both" '{"value":"patched"}'
  send DELETE "$DETAIL/olddelete"
  send DELETE "$DETAIL/both"
  send DELETE "$DETAIL/olddelete"
  send PATCH "$DETAIL/olddelete" '{"value":1}'
  hit "$DETAIL/oldpatch"
  hit "$DETAIL/both"
  psql_q "select 'v1', key, value from xcom_v1 union all
          select 'v2', key || ' ' || coalesce(mapped_length::text, '-') || ' ' || dag_result, value
            from xcom_v2 where key in ('plain','old','oldpatch','olddelete','both') order by 1, 2"
} > /tmp/xcom-out.txt
if [ "$MODE" = "--rust" ]; then
  if [ -f "$FALLBACK_LOG" ] && grep -q 'xcomEntries' "$FALLBACK_LOG"; then
    echo "xcom detail fell back to the original:" >&2
    grep 'xcomEntries' "$FALLBACK_LOG" >&2
    exit 1
  fi
fi
cat /tmp/xcom-out.txt
