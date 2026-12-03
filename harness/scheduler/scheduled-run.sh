#!/usr/bin/env bash
# U6 gate: the pending scheduled slot of `example_bash_operator` becomes the same run (and runs to
# completion) under the reference scheduler and under the Rust one.
#
#   harness/scheduler/scheduled-run.sh            # reference scheduler
#   harness/scheduler/scheduled-run.sh --rust     # native scheduler
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
P() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1"; }

sh scripts/db-reset.sh >/dev/null
# The seed's `next_dagrun` was computed when it was captured; wait for the dag-processor to move it
# to the slot after now so both schedulers see the same, future slot.
for _ in $(seq 1 60); do
  fresh=$(P "select count(*) from dag where last_parsed_time > now() - interval '2 minutes'")
  [ "$fresh" = "122" ] && break
  sleep 2
done
P "update dag set is_paused = false where dag_id = 'example_bash_operator'" >/dev/null
# The run is consumed by the reference worker; a worker left restarting by an earlier harness would
# leave the tasks queued forever.
$COMPOSE up -d airflow-worker >/dev/null 2>&1 || true
for _ in $(seq 1 60); do
  health=$(docker inspect -f '{{.State.Health.Status}}' airflow-original-airflow-worker-1 2>/dev/null || echo starting)
  [ "$health" = "healthy" ] && break
  sleep 2
done
$COMPOSE stop airflow-scheduler >/dev/null

SCHED=""
if [ "${1:-}" = "--rust" ]; then
  sh scripts/run-rust-scheduler.sh > /tmp/rust-scheduler.log 2>&1 &
  SCHED=$!
else
  $COMPOSE start airflow-scheduler >/dev/null
fi
cleanup() {
  [ -n "$SCHED" ] && kill "$SCHED" 2>/dev/null || true
  $COMPOSE start airflow-scheduler >/dev/null 2>&1 || true
}
trap cleanup EXIT

state=""
for _ in $(seq 1 120); do
  state=$(P "select coalesce(state, '') from dag_run where dag_id = 'example_bash_operator'")
  case "$state" in success|failed) break ;; esac
  sleep 1
done

echo "run=$(P "select run_id || '|' || logical_date || '|' || data_interval_start || '|' || data_interval_end || '|' || run_after || '|' || run_type || '|' || triggered_by || '|' || conf::text || '|' || coalesce(bundle_version, 'null') from dag_run where dag_id = 'example_bash_operator' order by id")"
echo "state=$state"
echo "tasks=$(P "select string_agg(distinct task_id, ',' order by task_id) from task_instance where dag_id = 'example_bash_operator'")"
echo "next=$(P "select next_dagrun || '|' || next_dagrun_data_interval_start || '|' || next_dagrun_data_interval_end || '|' || next_dagrun_create_after from dag where dag_id = 'example_bash_operator'")"
echo "tries=$(P "select string_agg(task_id || ':' || try_number || ':' || coalesce(state, 'null'), ',' order by task_id, try_number) from task_instance where dag_id = 'example_bash_operator'")"
