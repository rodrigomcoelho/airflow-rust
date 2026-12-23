#!/usr/bin/env bash
# start_from_trigger: a ready task with start_trigger_args is deferred by the scheduler
# (trigger row created, next_method/next_kwargs/timeout written) instead of queued to a worker,
# and the triggerer then starts it. A plain one, one with templated trigger kwargs, a mapped
# one, one whose trigger times out and a provider DateTimeSensor. Runs against the reference
# scheduler (original) or the native one (--rust); the triggerer stays the reference one.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

MODE="${1:-original}"
REST="$(cat .dev-token)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }

cp harness/scheduler/fixtures/start_from_trigger.py dags/
rm -f logs/trigger_fixture/start_from_trigger.log
cleanup() {
  pkill -f "airflow-scheduler" 2>/dev/null || true
  rm -f dags/start_from_trigger.py
  $COMPOSE start airflow-scheduler airflow-triggerer >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from dag where dag_id = 'start_from_trigger'")" = "1" ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from dag where dag_id = 'start_from_trigger'")" = "1" ] || {
  echo "the dag-processor did not pick up the fixture" >&2; exit 1; }
psql_q "update dag set is_paused = false where dag_id = 'start_from_trigger'" >/dev/null

# The triggerer stays down until the deferred snapshot is taken: otherwise it resumes the
# fast tasks while the loop below waits for all of them to be deferred at once.
$COMPOSE stop airflow-triggerer >/dev/null
if [ "$MODE" = "--rust" ]; then
  $COMPOSE stop airflow-scheduler >/dev/null
  (sh scripts/run-rust-scheduler.sh > /tmp/start-from-trigger-scheduler.log 2>&1 &)
  sleep 3
fi

curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"sft_1","logical_date":"2026-11-19T00:00:00Z"}' \
  http://localhost:8080/api/v2/dags/start_from_trigger/dagRuns

# The deferred state of every TI, while it waits: the trigger row and what the scheduler wrote.
# The trigger id is per run and not selected; the classpath and the kwargs are compared.
deferred_rows() {
  psql_q "select 'deferred=' || ti.task_id || '|map=' || ti.region_index || '|try=' || ti.try_number
                 || '|next=' || coalesce(ti.next_method, '-')
                 || '|next_kwargs=' || coalesce(ti.next_kwargs::text, '-')
                 || '|timeout=' || (ti.trigger_timeout is not null)::text
                 || '|trigger=' || coalesce(t.classpath, '-')
                 || '|kwargs=' || coalesce(t.kwargs::jsonb::text, '-')
            from task_instance ti left join trigger t on t.id = ti.trigger_id
           where ti.dag_id = 'start_from_trigger' and ti.run_id = 'sft_1'
             and ti.state = 'deferred'
           order by ti.task_id, ti.region_index"
}
# plain, templated, mapped (2), timeout, date_time.
for _ in $(seq 1 120); do
  [ "$(psql_q "select count(*) from task_instance where dag_id = 'start_from_trigger' and run_id = 'sft_1' and state = 'deferred'")" = "6" ] && break
  sleep 1
done
[ "$(psql_q "select count(*) from task_instance where dag_id = 'start_from_trigger' and run_id = 'sft_1' and state = 'deferred'")" = "6" ] || {
  echo "not every start_from_trigger task was deferred" >&2; exit 1; }
deferred_rows
# Now nothing can resume them behind the snapshot's back.
$COMPOSE start airflow-triggerer >/dev/null

state=""
for _ in $(seq 1 240); do
  state=$(psql_q "select coalesce(state, '') from dag_run where dag_id = 'start_from_trigger' and run_id = 'sft_1'")
  case "$state" in success|failed) break ;; esac
  sleep 1
done
printf 'run=%s\n' "$state"
# The end state of every TI, after the triggerer resumed them.
psql_q "select 'end=' || ti.task_id || '|map=' || ti.region_index || '|state=' || coalesce(ti.state, 'null')
               || '|try=' || ti.try_number || '|next=' || coalesce(ti.next_method, '-')
               || '|trigger=' || (ti.trigger_id is null)::text
               || '|queued=' || (ti.queued_dttm is not null)::text
               || '|started=' || (ti.start_date is not null)::text
          from task_instance ti
         where ti.dag_id = 'start_from_trigger' and ti.run_id = 'sft_1'
         order by ti.task_id, ti.region_index"
# What the triggerer rendered for each TI (the trigger log context).
printf 'rendered=%s\n' "$(sort logs/trigger_fixture/start_from_trigger.log 2>/dev/null | tr '\n' ' ')"
# No trigger row survives its task.
printf 'triggers=%s\n' "$(psql_q "select count(*) from trigger t
  where not exists (select 1 from task_instance ti where ti.trigger_id = t.id)
    and not exists (select 1 from callback c where c.trigger_id = t.id)
    and not exists (select 1 from asset_watcher aw where aw.trigger_id = t.id)")"
[ "$state" = "failed" ] || { echo "the timed-out trigger must fail the run" >&2; exit 1; }
