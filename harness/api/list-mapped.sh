#!/usr/bin/env bash
# `GET .../taskInstances/{task}/listMapped`: the expansion rows with their public map index and
# rendered map index, ordering/pagination, the two 404s, the shapes the unit proxies and the
# public task-instance reads addressed by the real dynamic region the mapped expansion created,
# including the native TaskCoordinateResolver outcomes (resolved, 400, 404, 409).
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
BASE="http://localhost:8080"
FALLBACK_LOG="/tmp/list-mapped-fallback.log"
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  rm -f "$FALLBACK_LOG"
  (PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/list-mapped-front.log 2>&1 &)
  for _ in $(seq 1 90); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 2
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
  BASE="http://localhost:18080"
fi
cleanup() { kill_own target/debug/run-original-stack; }
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
REST="$(cat .dev-token)"
psql_q "update dag set is_paused=false where dag_id='example_task_state_store_mapped'" >/dev/null
# Run creation goes through the reference api-server: the mapped expansion is the scheduler's job
# and this harness proves the read route, not our manual-run writer.
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"mapped_1","logical_date":"2026-11-19T00:00:00Z"}' \
  'http://localhost:8080/api/v2/dags/example_task_state_store_mapped/dagRuns'
for _ in $(seq 1 120); do
  [ "$(psql_q "select count(*) from task_instance where run_id='mapped_1' and task_id='process_table' and state='success'")" -ge 3 ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from task_instance where run_id='mapped_1' and task_id='process_table' and state='success'")" -ge 3 ] || {
  echo "the mapped task did not expand and finish" >&2; exit 1; }
psql_q "update dag set is_paused=false where dag_id='fixed_task_loop'" >/dev/null
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"loop_1","logical_date":"2026-11-19T00:00:00Z"}' \
  'http://localhost:8080/api/v2/dags/fixed_task_loop/dagRuns'
for _ in $(seq 1 120); do
  [ "$(psql_q "select count(*) from task_instance where dag_id='fixed_task_loop' and run_id='loop_1' and task_id='accumulate.increment' and state='success'")" -ge 3 ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from task_instance where dag_id='fixed_task_loop' and run_id='loop_1' and task_id='accumulate.increment' and state='success'")" -ge 3 ] || {
  echo "the loop task did not finish" >&2; exit 1; }
for _ in $(seq 1 120); do
  loop_state=$(psql_q "select coalesce(state, '-') from dag_run where dag_id='fixed_task_loop' and run_id='loop_1'")
  case "$loop_state" in
    success) break ;;
    failed) echo "the loop run failed: $loop_state" >&2; exit 1 ;;
  esac
  sleep 2
done
[ "$loop_state" = "success" ] || {
  echo "the loop run did not finish: $loop_state" >&2; exit 1
}
LOOP_REGION="$(psql_q "select distinct region_id from task_instance
                       where dag_id='fixed_task_loop' and run_id='loop_1'
                         and task_id='accumulate.increment' limit 1")"
LOOP='/api/v2/dags/fixed_task_loop/dagRuns/loop_1/taskInstances/accumulate.increment'

psql_q "update task_instance set start_date='2026-11-19T00:00:01Z', end_date='2026-11-19T00:00:02Z',
               duration=1.0, queued_dttm='2026-11-19T00:00:00.5Z',
               scheduled_dttm='2026-11-19T00:00:00.4Z', pid=123, hostname='worker-host',
               unixname='default'
         where dag_id='example_task_state_store_mapped' and run_id='mapped_1'" >/dev/null
psql_q "update dag_run set run_after='2026-11-19T00:00:00.000001Z'
         where dag_id='example_task_state_store_mapped' and run_id='mapped_1'" >/dev/null
psql_q "update dag_version set created_at='2026-11-19T00:00:00Z'
         where dag_id='example_task_state_store_mapped'" >/dev/null
psql_q "update task_instance set start_date='2026-11-19T00:00:01Z', end_date='2026-11-19T00:00:02Z',
               duration=1.0, queued_dttm='2026-11-19T00:00:00.5Z',
               scheduled_dttm='2026-11-19T00:00:00.4Z', pid=123, hostname='worker-host',
               unixname='default'
         where dag_id='fixed_task_loop' and run_id='loop_1'" >/dev/null
psql_q "update dag_run set run_after='2026-11-19T00:00:00.000001Z'
         where dag_id='fixed_task_loop' and run_id='loop_1'" >/dev/null
psql_q "update dag_version set created_at='2026-11-19T00:00:00Z'
         where dag_id='fixed_task_loop'" >/dev/null

TI='/api/v2/dags/example_task_state_store_mapped/dagRuns/mapped_1/taskInstances/process_table'
REGION="$(psql_q "select region_id from task_instance
                    where dag_id='example_task_state_store_mapped' and run_id='mapped_1'
                      and task_id='process_table' and region_index=0 limit 1")"
[ -n "$REGION" ] || { echo "the mapped task has no dynamic region" >&2; exit 1; }
TILIST='/api/v2/dags/example_task_state_store_mapped/dagRuns/mapped_1/taskInstances'
LOOP_LIST='/api/v2/dags/fixed_task_loop/dagRuns/loop_1/taskInstances'
LOOP_ID="$(psql_q "select node_id from dynamic_region where id='$LOOP_REGION' limit 1")"
psql_q "update task_instance set updated_at='2026-11-19T00:00:08Z',
               try_number=case when region_index=1 then 2 else 1 end,
               operator='BashOperator',
               executor=case when region_index=1 then 'LocalExecutor' else null end,
               custom_operator_name=case when region_index=1 then 'MappedOp' else null end
         where dag_id='example_task_state_store_mapped' and run_id='mapped_1'
           and task_id='process_table'" >/dev/null
hit() {
  printf '### %s\n' "$(printf '%s' "$1" | sed -E 's/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/<uuid>/g')"
  curl -sS -o /tmp/list-mapped-body.json -w 'status=%{http_code}\n' \
    -H "Authorization: Bearer $REST" "$BASE$1"
  sed -E 's/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/<uuid>/g' \
    /tmp/list-mapped-body.json
  echo
}

{
  hit "$TI/listMapped"
  hit "$TI/listMapped?limit=1&offset=1"
  hit "$TI/listMapped?order_by=-map_index"
  hit "$TI/listMapped?order_by=rendered_map_index"
  hit "$TI/listMapped?state=success"
  hit "$TI/listMapped?map_index=1"
  hit "$TI/listMapped?region_id=00000000-0000-0000-0000-000000000000&region_index=1"
  hit "$TI/listMapped?order_by=nope"
  hit "$TI/listMapped?limit=-1"
  hit '/api/v2/dags/example_task_state_store_mapped/dagRuns/mapped_1/taskInstances/get_tables/listMapped'
  hit '/api/v2/dags/example_task_state_store_mapped/dagRuns/mapped_1/taskInstances/nope/listMapped'
  # Every listMapped filter, region coordinate and pydantic/order error.
  hit "$TI/listMapped?order_by=map_index"
  hit "$TI/listMapped?order_by=rendered_map_index&limit=2&offset=1"
  hit "$TI/listMapped?updated_at_gte=2026-11-19T00:00:08Z&updated_at_lte=2026-11-19T00:01:00Z"
  hit "$TI/listMapped?duration_gte=0.5&duration_lte=2"
  hit "$TI/listMapped?logical_date_lte=2026-11-19T00:00:00Z"
  hit "$TI/listMapped?run_after_gte=2026-11-19T00:00:00Z"
  hit "$TI/listMapped?start_date_gte=2026-11-19T00:00:01Z&end_date_lte=2026-11-19T00:00:02Z"
  hit "$TI/listMapped?pool=default_pool&queue=default"
  hit "$TI/listMapped?pool_name_pattern=default&pool_name_prefix_pattern=def"
  hit "$TI/listMapped?queue_name_pattern=default&queue_name_prefix_pattern=def"
  hit "$TI/listMapped?executor=LocalExecutor"
  hit "$TI/listMapped?version_number=1"
  hit "$TI/listMapped?version_number=999"
  hit "$TI/listMapped?try_number=2"
  hit "$TI/listMapped?try_number=1"
  hit "$TI/listMapped?operator=BashOperator"
  hit "$TI/listMapped?operator_name_pattern=Mapped"
  hit "$TI/listMapped?operator_name_prefix_pattern=Mapped"
  hit "$TI/listMapped?map_index=0&map_index=2"
  hit "$TI/listMapped?rendered_map_index_pattern=1"
  hit "$TI/listMapped?rendered_map_index_prefix_pattern=1"
  hit "$TI/listMapped?rendered_map_index_pattern=~"
  hit "$TI/listMapped?region_id=$REGION"
  hit "$TI/listMapped?region_id=$REGION&region_index=0"
  hit "$TI/listMapped?state=success&map_index=1"
  hit "$TI/listMapped?task_id=x&cursor=&dag_id_pattern=x&unknown=1"
  hit "$TI/listMapped?region_index=0"
  hit "$TI/listMapped?region_id=nope"
  hit "$TI/listMapped?region_index=-2"
  hit "$TI/listMapped?order_by=nope&region_index=0"
  hit "$TI/listMapped?limit=-1&region_index=0"
  hit "$TI/listMapped?state=bogus&limit=-1"
  hit "$TI/listMapped?map_index=x&try_number=y&version_number=z&limit=-1&offset=-2&region_id=nope&region_index=-2"
  hit "$TILIST?updated_at_gte=2026-11-19T00:00:08Z"
  hit "$TILIST?operator=BashOperator&try_number=2"
  hit "$TILIST?version_number=1"
  hit "$TILIST?pool_name_pattern=default&queue_name_pattern=default&executor=LocalExecutor"
  hit "$TILIST?rendered_map_index_pattern=1&range=ignored"
  hit "$TILIST?region_id=$REGION&region_index=0&operator=BashOperator"
  hit "$TILIST?loop_id=$LOOP_ID"
  hit "$TILIST?region_index=0"
  hit "$TILIST?iteration=1"
  hit "$LOOP_LIST?loop_id=$LOOP_ID"
  hit "$LOOP_LIST?loop_id=$LOOP_ID&iteration=1"
  hit "$LOOP_LIST?loop_id=$LOOP_ID&iteration=2"
  hit "$LOOP_LIST?loop_id=missing"

  # The real dynamic region the 3.4.1 scheduler created for the mapped expansion.
  hit "$TI?region_id=$REGION&region_index=0"
  hit "$TI/0?region_id=$REGION&region_index=0"
  hit "$TI/tries?map_index=0&region_id=$REGION&region_index=0"
  hit "$TI/tries/1?map_index=0&region_id=$REGION&region_index=0"
  hit "$TI/0/tries/1?region_id=$REGION&region_index=0"
  hit "$TI/tries?map_index=0"
  hit "$TI/tries/1?map_index=0"
  hit "$TI/tries?map_index=1"
  hit "$TI/tries/1?map_index=1"
  hit "$TI/tries?map_index=7"
  hit "$TI/tries/1?map_index=7"
  hit "$TI?region_id=$REGION"
  hit "$TI/tries?region_id=$REGION"
  hit "$LOOP"
  hit "$LOOP?region_id=$LOOP_REGION"
  hit "$LOOP?region_id=$LOOP_REGION&region_index=2"
  hit "$LOOP/tries?region_id=$LOOP_REGION&region_index=2"
  hit "$LOOP/tries/1?region_id=$LOOP_REGION&region_index=2"
  hit "$TI/dependencies?region_id=$REGION&region_index=0"
  hit "$TI/links?region_id=$REGION&region_index=0"
  hit "$TI/logs/0?region_id=$REGION&region_index=0"
  hit "$TI?region_index=0"
  hit "$TI/tries/1?region_index=0"
  hit "$TI/tries/1?region_id=nope"
  hit "$TI/tries/1?region_id=$REGION&region_index=-2"
  hit "$TI/tries/1?map_index=2&region_id=$REGION&region_index=0"
  hit "$TI/tries?map_index=-2"
  hit "$TI/tries?map_index=x"
  hit "$TI/tries/1?map_index=x&region_id=nope&region_index=-2"
  hit "$TI/tries/abc?map_index=x&region_id=nope&region_index=-2"
  hit "$TI/logs/0?region_index=0"
  hit "$TI/links?region_id=nope"

  # Mapped detail/tries routes: path map_index, ignored query map_index, region conflicts.
  hit "$TI/0"
  hit "$TI/0?map_index=x"
  hit "$TI/0?map_index=1"
  hit "$TI/7"
  hit "$TI/-1"
  hit "$TI/-2"
  hit "$TI/x"
  hit "$TI/0/tries"
  hit '/api/v2/dags/example_task_state_store_mapped/dagRuns/mapped_1/taskInstances/nope/0'
  hit '/api/v2/dags/example_task_state_store_mapped/dagRuns/mapped_1/taskInstances/nope/0/tries'
  hit "$TI/0/tries?region_id=$REGION&region_index=0"
  hit "$TI/0/tries/2?region_id=$REGION&region_index=0"
  hit "$TI/0/tries/2"
  hit "$TI/0/tries/abc"
  hit "$TI/0/tries/abc?region_id=$REGION&region_index=0"
  hit "$TI/x?region_id=nope&region_index=-2"
  hit "$TI/x/tries/abc?map_index=x&region_id=nope&region_index=-2"
  hit "$TI/0?region_index=0"
  hit "$TI/0?region_id=$REGION&region_index=1"
  hit "$TI/0/tries?region_id=$REGION&region_index=1"
  hit "$LOOP/0"
  hit "$LOOP/2?region_id=$LOOP_REGION&region_index=2"
  hit "$LOOP/0/tries"
  hit "$LOOP/2/tries/1?region_id=$LOOP_REGION&region_index=2"

  # Two live top-level producers at index 0: the resolver rejects the ambiguous address.
  DUP_REGION="$(psql_q "insert into dynamic_region
      (id, dag_id, run_id, node_id, parent_region_id, parent_region_index,
       forked_from_region_id, family_root_id, path, resumes_from_index, slot_key, created_at)
      select id, 'example_task_state_store_mapped', 'mapped_1', 'process_table',
             null, null, null, id, '\\x'::bytea, 0, null, now()
        from (select gen_random_uuid() as id) r returning id")"
  psql_q "update task_instance set region_id='$DUP_REGION', region_index=0
           where dag_id='example_task_state_store_mapped' and run_id='mapped_1'
             and task_id='process_table' and region_index=1" >/dev/null
  hit "$TI/tries?map_index=0"
  hit "$TI/tries/1?map_index=0"
  hit "$TI/0/tries"
  hit "$TI/0"
} > /tmp/list-mapped-out.txt
if [ "$MODE" = "--rust" ]; then
  if grep -Eq '^GET /api/v2/dags/[^ ]+/dagRuns/[^ ]+/taskInstances/[^/ ]+/([0-9]+|-[0-9]+|x|abc)([/?]|$)' "$FALLBACK_LOG"; then
    echo "mapped task-instance reads fell back to the original:" >&2
    cat "$FALLBACK_LOG" >&2
    exit 1
  fi
fi
cat /tmp/list-mapped-out.txt
