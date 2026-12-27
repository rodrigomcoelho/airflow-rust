#!/usr/bin/env bash
# U5 gate: the native dag-processor converges on the seed — same DAG rows, no version churn — and
# reports a finished DagProcessorJob.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(pwd)/harness/dagproc"
psql_q() {
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null
}

# `airflow dag-processor` dispatches to the binary with the same arguments.
dispatch=$(AIRFLOW_DAGPROC_BIN=/bin/echo target/debug/airflow dag-processor --num-runs 1)
[ "$dispatch" = "--num-runs 1" ] || { echo "airflow dag-processor dispatch: $dispatch" >&2; exit 1; }
echo "cli=--num-runs 1"

# The seed rows are recent enough to look parsed, but the seed has no `dag_warning` or
# `deadline_alert` rows: wait until the reference has parsed every Dag again after the reset.
reset_at=$(psql_q "select now()")
sh scripts/db-reset.sh >/dev/null
fresh=0
previous=-1
total=0
for _ in $(seq 1 120); do
  total=$(psql_q "select count(*) from dag where is_stale = false")
  fresh=$(psql_q "select count(*) from dag where is_stale = false and last_parsed_time > '$reset_at'")
  if [ "${fresh:-0}" = "${total:-0}" ] && [ "${fresh:-0}" -ge 122 ] && [ "$fresh" = "$previous" ]; then break; fi
  previous=$fresh
  sleep 2
done
[ "$fresh" = "$total" ] || { echo "the reference reparsed $fresh of $total Dags" >&2; exit 1; }

dump() {
  local prefix="$1"
  psql_q "select json_agg(t)::text from (select * from dag order by dag_id) t" > "$prefix-dag.json"
  psql_q "select json_agg(json_build_object('dag_id', dag_id, 'dag_hash', dag_hash, 'version', (select version_number from dag_version where id = dag_version_id)) order by dag_id)::text from serialized_dag" > "$prefix-hashes.json"
  psql_q "select json_agg(t)::text from (select dag_id, version_number, bundle_name, bundle_version from dag_version order by dag_id, version_number) t" > "$prefix-versions.json"
  psql_q "select count(*) from dag_code" > "$prefix-codes.txt"
  psql_q "select coalesce(json_agg(json_build_object('dag_id', dag_id, 'warning_type', warning_type, 'message', message) order by dag_id, warning_type), '[]')::text from dag_warning where warning_type <> 'asset conflict'" > "$prefix-warnings.json"
}
dump "$WORK/daemon-before"

# The original processor must not race the native one.
$COMPOSE stop airflow-dag-processor >/dev/null

ROOTS="$(mktemp -d "$(pwd)/harness/dagproc/.roots.XXXXXX")"
trap 'rm -rf "$ROOTS"' EXIT
ROOTS_MAP="$(sh harness/lib/dagproc-roots.sh "$ROOTS")"

RUST_DAGPROC_BUNDLE_ROOT_MAP="$ROOTS_MAP" \
RUST_DAGPROC_CHILD="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml run --rm -T -i --no-deps -v $PWD/scripts:/scripts:ro -v $WORK:/work:rw --entrypoint python airflow-dag-processor /scripts/dagproc_child.py" \
RUST_DAGPROC_WORKDIR="$WORK" \
RUST_DAGPROC_CHILD_WORK=/work \
  target/debug/airflow-dagproc --num-runs 1 > /tmp/dagproc-daemon.log 2>&1 || {
  tail -20 /tmp/dagproc-daemon.log; $COMPOSE start airflow-dag-processor >/dev/null 2>&1; exit 1; }

dump "$WORK/daemon-after"
job=$(psql_q "select state || '|' || (end_date is not null)::text from job where job_type = 'DagProcessorJob' order by id desc limit 1")
$COMPOSE start airflow-dag-processor >/dev/null 2>&1

tail -3 /tmp/dagproc-daemon.log
echo "job=$job"
[ "$job" = "success|true" ] || { echo "the DagProcessorJob did not finish" >&2; exit 1; }
.venv/bin/python harness/dagproc/compare-daemon.py "$WORK/daemon-before" "$WORK/daemon-after"
