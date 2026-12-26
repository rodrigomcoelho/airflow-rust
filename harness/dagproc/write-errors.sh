#!/usr/bin/env bash
# A Dag that cannot be serialized is an import error of its file and the other Dag of the file
# is still written: same `dag`/`serialized_dag`/`import_error` rows under the reference
# dag-processor and under the native one. A Dag whose row PostgreSQL rejects (a NUL in jsonb) is
# the documented difference: 3.4.1 loses the whole file, the native processor keeps the good Dag.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(pwd)/harness/dagproc"
FIXTURES="$WORK/fixtures"
psql_q() {
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null
}

install_fixtures() { cp "$FIXTURES/write_errors.py" "$FIXTURES/write_errors_nul.py" dags/; }
remove_fixtures() { rm -f dags/write_errors.py dags/write_errors_nul.py; }

attempted() {
  local count
  # grep -c reads the whole stream: with `pipefail`, `grep -q` would make `docker compose logs`
  # die on SIGPIPE and the pipeline fail even when the line is there.
  count=$($COMPOSE logs --since "$SINCE" airflow-dag-processor 2>/dev/null | grep -c "write_errors_nul.py" || true)
  [ "${count:-0}" -gt 0 ]
}

converged() {
  local errors dags fresh total
  errors=$(psql_q "select count(*) from import_error where filename = 'write_errors.py'")
  dags=$(psql_q "select count(*) from dag where dag_id = 'write_probe_good'")
  fresh=$(psql_q "select count(*) from dag where is_stale = false and last_parsed_time > now() - interval '3 minutes'")
  total=$(psql_q "select count(*) from dag where is_stale = false")
  # The NUL file leaves nothing in the database under 3.4.1: its failed write is only in the log.
  attempted || return 1
  [ "$errors" = "1" ] && [ "$dags" = "1" ] && [ "$fresh" = "$total" ]
}

dump() {
  local prefix="$1"
  psql_q "select coalesce(json_agg(t), '[]')::text from (select * from dag where dag_id in ('write_probe_good', 'write_probe_bad') order by dag_id) t" \
    > "$prefix-dag.json"
  psql_q "select coalesce(json_agg(json_build_object('dag_id', dag_id, 'dag_hash', dag_hash) order by dag_id), '[]')::text from serialized_dag where dag_id in ('write_probe_good', 'write_probe_bad')" \
    > "$prefix-serialized.json"
  psql_q "select coalesce(json_agg(json_build_object('bundle_name', bundle_name, 'filename', filename, 'source_reference', source_reference, 'stacktrace', stacktrace) order by filename), '[]')::text from import_error where filename = 'write_errors.py'" \
    > "$prefix-errors.json"
  psql_q "select coalesce(json_agg(t), '[]')::text from (select * from dag where dag_id in ('write_nul_good', 'write_nul_bad') order by dag_id) t" \
    > "$prefix-nul-dag.json"
  psql_q "select coalesce(json_agg(json_build_object('dag_id', dag_id, 'dag_hash', dag_hash) order by dag_id), '[]')::text from serialized_dag where dag_id in ('write_nul_good', 'write_nul_bad')" \
    > "$prefix-nul-serialized.json"
  psql_q "select coalesce(json_agg(json_build_object('bundle_name', bundle_name, 'filename', filename, 'source_reference', source_reference, 'stacktrace', stacktrace) order by filename), '[]')::text from import_error where filename = 'write_errors_nul.py'" \
    > "$prefix-nul-errors.json"
}

trap 'remove_fixtures; [ -n "${NATIVE_PID:-}" ] && kill "$NATIVE_PID" 2>/dev/null; [ -n "${ROOTS:-}" ] && rm -rf "$ROOTS"; $COMPOSE start airflow-dag-processor >/dev/null 2>&1 || true' EXIT

# Reference run.
install_fixtures
sh scripts/db-reset.sh >/dev/null
SINCE="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
# The reference dag-processor re-parses the corpus after the reset: a loaded machine needs more
# than the default three minutes. DAGPROC_REFERENCE_WAIT is in seconds.
for _ in $(seq 1 $(( ${DAGPROC_REFERENCE_WAIT:-180} / 2 ))); do converged && break; sleep 2; done
converged || {
  echo "the reference did not converge" >&2
  psql_q "select 'errors=' || (select count(*) from import_error where filename = 'write_errors.py')
              || ' probe_dags=' || (select count(*) from dag where dag_id like 'write_probe_%')
              || ' fresh=' || (select count(*) from dag where is_stale = false and last_parsed_time > now() - interval '3 minutes')
              || ' total=' || (select count(*) from dag where is_stale = false)" >&2
  exit 1
}
dump "$WORK/write-errors-reference"
remove_fixtures

# Native run on a clean database.
sh scripts/db-reset.sh >/dev/null
$COMPOSE stop airflow-dag-processor >/dev/null
install_fixtures
ROOTS="$(mktemp -d "$(pwd)/harness/dagproc/.roots.XXXXXX")"
ROOTS_MAP="$(sh harness/lib/dagproc-roots.sh "$ROOTS")"
RUST_DAGPROC_BUNDLE_ROOT_MAP="$ROOTS_MAP" \
RUST_DAGPROC_CHILD="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml run --rm -T -i --no-deps -v $PWD/scripts:/scripts:ro -v $WORK:/work:rw --entrypoint python airflow-dag-processor /scripts/dagproc_child.py" \
RUST_DAGPROC_WORKDIR="$WORK" \
RUST_DAGPROC_CHILD_WORK=/work \
  target/debug/airflow-dagproc --num-runs 1 > /tmp/dagproc-write-errors.log 2>&1 &
NATIVE_PID=$!
wait "$NATIVE_PID" || {
  tail -20 /tmp/dagproc-write-errors.log; exit 1; }
NATIVE_PID=
dump "$WORK/write-errors-native"

.venv/bin/python harness/dagproc/compare-write-errors.py "$WORK/write-errors-reference" "$WORK/write-errors-native"
