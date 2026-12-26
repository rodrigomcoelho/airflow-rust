#!/usr/bin/env bash
# U6 gate: a file with a syntax error and a duplicate dag_id produce the same import_error and
# dag_warning rows under the reference dag-processor and under the native one.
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

install_fixtures() {
  cp "$FIXTURES/broken_syntax.py" "$FIXTURES/duplicate_canary.py" dags/
}
remove_fixtures() {
  rm -f dags/broken_syntax.py dags/duplicate_canary.py
}

converged() {
  local errors warnings fresh total
  errors=$(psql_q "select count(*) from import_error where filename = 'broken_syntax.py'")
  warnings=$(psql_q "select count(*) from dag_warning where dag_id = 'canary' and warning_type = 'duplicate dag id'")
  fresh=$(psql_q "select count(*) from dag where is_stale = false and last_parsed_time > now() - interval '3 minutes'")
  total=$(psql_q "select count(*) from dag where is_stale = false")
  # fresh = total, not the seed count: the bundle may define more Dags than the seed database
  # (a new file in dags/), and the seed count would then never be reached.
  [ "$errors" = "1" ] && [ "$warnings" = "1" ] && [ "$fresh" = "$total" ]
}

dump() {
  psql_q "select coalesce(json_agg(json_build_object('bundle_name', bundle_name, 'filename', filename, 'source_reference', source_reference, 'stacktrace', stacktrace) order by bundle_name, filename), '[]')::text from import_error" \
    > "$1-errors.json"
  psql_q "select coalesce(json_agg(json_build_object('dag_id', dag_id, 'warning_type', warning_type, 'message', message) order by dag_id, warning_type), '[]')::text from dag_warning where warning_type <> 'asset conflict'" \
    > "$1-warnings.json"
}

trap 'remove_fixtures; [ -n "${ROOTS:-}" ] && rm -rf "$ROOTS"; $COMPOSE start airflow-dag-processor >/dev/null 2>&1 || true' EXIT

# Reference run.
install_fixtures
sh scripts/db-reset.sh >/dev/null
# The reference dag-processor re-parses the corpus after the reset: a loaded machine needs more
# than the default three minutes. DAGPROC_REFERENCE_WAIT is in seconds.
for _ in $(seq 1 $(( ${DAGPROC_REFERENCE_WAIT:-180} / 2 ))); do converged && break; sleep 2; done
converged || {
  echo "the reference did not converge" >&2
  psql_q "select 'errors=' || (select count(*) from import_error where filename = 'broken_syntax.py')
              || ' warnings=' || (select count(*) from dag_warning where dag_id = 'canary' and warning_type = 'duplicate dag id')
              || ' fresh=' || (select count(*) from dag where is_stale = false and last_parsed_time > now() - interval '3 minutes')
              || ' total=' || (select count(*) from dag where is_stale = false)" >&2
  exit 1
}
dump "$WORK/errors-reference"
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
  target/debug/airflow-dagproc --num-runs 1 > /tmp/dagproc-errors.log 2>&1 || {
  tail -20 /tmp/dagproc-errors.log; exit 1; }
dump "$WORK/errors-native"

.venv/bin/python harness/dagproc/compare-errors.py "$WORK/errors-reference" "$WORK/errors-native"
