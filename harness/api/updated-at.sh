#!/usr/bin/env bash
# A/B of task_instance.updated_at: one run (creation), one retry, one skipped task and its
# skipped downstream, one clear. Every row prints "updated_at is not null" and
# "updated_at >= start_date"; both modes must print the same.
#
#   sh harness/api/updated-at.sh            # reference
#   sh harness/api/updated-at.sh --rust     # native
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/reference.sh
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
P() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null | tr -d '\r'; }
TOKEN="$(cat .dev-token)"
PROBE=updated_at_probe
RUN=updated_at_1
WORK="/tmp/updated-at-$([ "$MODE" = "--rust" ] && echo rust || echo original)"
rm -rf "$WORK" && mkdir -p "$WORK"
# The deferred task parks on this file; the triggerer sees the same logs mount.
GATE="$PWD/logs/trigger_fixture/updated-at-gate"
mkdir -p "$(dirname "$GATE")"
rm -f "$GATE"

FRONT=""
SCHED=""
DAGS_DIR=""
cleanup() {
  [ -z "$FRONT" ] || kill "$FRONT" 2>/dev/null || true
  [ -z "$SCHED" ] || kill "$SCHED" 2>/dev/null || true
  kill_own target/debug/run-original-stack
  kill_own target/debug/airflow-scheduler
  [ -z "$DAGS_DIR" ] || rm -f "$DAGS_DIR/$PROBE.py"
  rm -f "$GATE"
  $COMPOSE start airflow-scheduler airflow-worker airflow-triggerer >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
$COMPOSE up -d >/dev/null 2>&1
API_CTR=$($COMPOSE ps -q airflow-apiserver)
DAGS_DIR=$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/opt/airflow/dags"}}{{.Source}}{{end}}{{end}}' "$API_CTR")
[ -n "$DAGS_DIR" ] || { echo "cannot find the stack's dags mount" >&2; exit 1; }
cp harness/api/fixtures/updated_at_probe.py "$DAGS_DIR/"
$COMPOSE restart airflow-dag-processor >/dev/null
for _ in $(seq 1 90); do
  code=$(curl -s -o /dev/null -m 2 -w '%{http_code}' http://localhost:8080/api/v2/monitor/health || true)
  [ "$code" = "200" ] && break
  sleep 2
done
[ "$code" = "200" ] || { echo "the reference API did not become healthy" >&2; exit 1; }
for _ in $(seq 1 120); do
  [ "$(P "select count(*) from dag where dag_id = '$PROBE'")" = "1" ] && break
  sleep 2
done
if [ "$(P "select count(*) from dag where dag_id = '$PROBE'")" != "1" ]; then
  echo "the updated_at probe Dag was not parsed" >&2
  P "select filename || '|' || coalesce(stacktrace, '') from import_error" >&2 || true
  exit 1
fi

BASE=http://localhost:8080
if [ "$MODE" = "--rust" ]; then
  kill_own target/debug/run-original-stack
  PORT=18080 sh scripts/run-rust-server.sh > "$WORK/front.log" 2>&1 &
  FRONT=$!
  for _ in $(seq 1 150); do
    code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
    [ "$code" = "200" ] && break
    sleep 2
  done
  [ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; tail -30 "$WORK/front.log" >&2; exit 1; }
  BASE=http://localhost:18080
  $COMPOSE stop airflow-scheduler >/dev/null
  assert_stopped airflow-scheduler
  sh scripts/run-rust-scheduler.sh --num-runs 120 > "$WORK/scheduler.log" 2>&1 &
  SCHED=$!
fi

api() { curl -sS -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' "$@"; }

api -X PATCH -d '{"is_paused": false}' "$BASE/api/v2/dags/$PROBE" > /dev/null
status=$(api -o "$WORK/trigger.json" -w '%{http_code}' -X POST \
  -d "{\"dag_run_id\":\"$RUN\",\"logical_date\":\"2026-12-01T00:00:00Z\"}" \
  "$BASE/api/v2/dags/$PROBE/dagRuns")
[ "$status" = "200" ] || { echo "trigger failed: $status $(cat "$WORK/trigger.json")" >&2; exit 1; }

state=""
deferred_at=""
for _ in $(seq 1 180); do
  state=$(P "select state from dag_run where dag_id = '$PROBE' and run_id = '$RUN'")
  case "$state" in success|failed) break ;; esac
  # The moment the deferred task parked, from the row itself (no clock to compare).
  if [ -z "$deferred_at" ] && \
     [ "$(P "select state from task_instance where dag_id = '$PROBE' and run_id = '$RUN' and task_id = 'deferred'")" = "deferred" ]; then
    deferred_at=$(P "select updated_at from task_instance where dag_id = '$PROBE' and run_id = '$RUN' and task_id = 'deferred'")
    touch "$GATE"
  fi
  sleep 2
done
case "$state" in
  success|failed) ;;
  *) echo "the run did not finish: $state" >&2; exit 1 ;;
esac

echo "created|$(P "select string_agg(distinct task_id, ',' order by task_id) from task_instance where dag_id = '$PROBE' and run_id = '$RUN'")"

# Freeze the database: the clear below is the only writer from here on.
if [ "$MODE" = "--rust" ]; then
  assert_stopped airflow-scheduler
  kill "$SCHED" 2>/dev/null || true
  wait "$SCHED" 2>/dev/null || true
  SCHED=""
  kill_own target/debug/airflow-scheduler
  $COMPOSE stop airflow-worker >/dev/null 2>&1 || true
else
  $COMPOSE stop airflow-scheduler airflow-worker >/dev/null 2>&1 || true
fi

# The scenario must actually have happened, or an identical dump proves nothing.
[ "$(P "select count(*) from task_instance where dag_id = '$PROBE' and run_id = '$RUN' and task_id = 'flaky'")" = "2" ] \
  || { echo "the retry attempt is missing" >&2; exit 1; }
[ "$(P "select state from task_instance where dag_id = '$PROBE' and run_id = '$RUN' and task_id = 'skipped'")" = "skipped" ] \
  || { echo "the skipped task is missing" >&2; exit 1; }
[ "$(P "select state from task_instance where dag_id = '$PROBE' and run_id = '$RUN' and task_id = 'downstream'")" = "skipped" ] \
  || { echo "the skipped downstream is missing" >&2; exit 1; }
[ "$(P "select state from task_instance where dag_id = '$PROBE' and run_id = '$RUN' and task_id = 'deferred'")" = "success" ] \
  || { echo "the deferred task did not resume to success" >&2; exit 1; }
[ -n "$deferred_at" ] || { echo "the deferred task never parked" >&2; exit 1; }
# Not only "not null" (the insert already gives that): the resume is after the deferral.
[ "$(P "select (updated_at > '$deferred_at'::timestamptz)::text from task_instance where dag_id = '$PROBE' and run_id = '$RUN' and task_id = 'deferred'")" = "true" ] \
  || { echo "the deferred task's updated_at is not after the deferral" >&2; exit 1; }
# The skipped downstream has no start of its own: it must be after its upstream ended.
[ "$(P "select (d.updated_at >= u.end_date)::text from task_instance d join task_instance u on u.dag_id = d.dag_id and u.run_id = d.run_id and u.task_id = 'skipped' where d.dag_id = '$PROBE' and d.run_id = '$RUN' and d.task_id = 'downstream'")" = "true" ] \
  || { echo "the skipped downstream's updated_at is before its upstream's end" >&2; exit 1; }
echo "check|deferred|updated_at>deferral|true"
echo "check|downstream|updated_at>=upstream.end_date|true"

before=$(P "select updated_at from task_instance where dag_id = '$PROBE' and run_id = '$RUN' and task_id = 'clear_me' and working_set")
# only_failed defaults to true: a succeeded task is only cleared when it is false.
status=$(api -o "$WORK/clear.json" -w '%{http_code}' -X POST \
  -d "{\"dry_run\":false,\"only_failed\":false,\"task_ids\":[\"clear_me\"],\"dag_run_id\":\"$RUN\"}" \
  "$BASE/api/v2/dags/$PROBE/clearTaskInstances")
[ "$status" = "200" ] || { echo "clear failed: $status $(cat "$WORK/clear.json")" >&2; exit 1; }
current=$(P "select id from task_instance where dag_id = '$PROBE' and run_id = '$RUN' and task_id = 'clear_me' and working_set order by id desc limit 1")
after=$(P "select updated_at from task_instance where id = '$current'::uuid")
[ "$before" != "$after" ] || { echo "the clear did not touch clear_me" >&2; exit 1; }

P "
  select task_id || '|' || try_number || '|' || coalesce(working_set::text, 'null') || '|' ||
         coalesce((updated_at is not null)::text, 'null') || '|' ||
         coalesce((updated_at >= start_date)::text, 'null')
    from task_instance
   where dag_id = '$PROBE' and run_id = '$RUN'
   order by task_id, try_number, id"
assert_native
