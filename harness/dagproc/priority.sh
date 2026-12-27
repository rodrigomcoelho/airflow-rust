#!/usr/bin/env bash
# U6: the dag-processor consumes `dag_priority_parsing_request` (the `PUT /parseDagFile` queue),
# reparses the file and leaves requests of bundles it does not own alone.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
# The child writes its manifests here; a scratch dir keeps the committed fixtures untouched.
WORK="$(mktemp -d "$(pwd)/harness/dagproc/.priority.XXXXXX")"
psql_q() {
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null
}
cleanup() {
  [ -n "${ROOTS:-}" ] && rm -rf "$ROOTS"
  rm -rf "$WORK"
  $COMPOSE start airflow-dag-processor >/dev/null 2>&1 || true
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
# The seed decides how many Dags a full parse must refresh (the reference image ships the count).
expected=$(psql_q "select count(*) from dag where not is_stale")
for _ in $(seq 1 60); do
  fresh=$(psql_q "select count(*) from dag where last_parsed_time > now() - interval '2 minutes'")
  [ "$fresh" = "$expected" ] && break
  sleep 2
done

DAG_FILE=$(psql_q "select bundle_name || '|' || relative_fileloc from dag where dag_id = 'canary'")
IFS='|' read -r BUNDLE FILELOC <<<"$DAG_FILE"
[ -n "$BUNDLE" ] && [ -n "$FILELOC" ] || { echo "canary has no bundle/fileloc" >&2; exit 1; }
# The original processor polls every few seconds: stop it before the request is queued, or it may
# claim the row before the native run starts.
if [ "$MODE" = "--rust" ]; then
  $COMPOSE stop airflow-dag-processor >/dev/null
fi
MARKER=$(psql_q "select now()")
psql_q "insert into dag_priority_parsing_request (id, bundle_name, relative_fileloc)
        values (md5('$BUNDLE|$FILELOC'), '$BUNDLE', '$FILELOC'),
               (md5('nope-bundle|nope.py'), 'nope-bundle', 'nope.py')" >/dev/null

if [ "$MODE" = "--rust" ]; then
  ROOTS="$(mktemp -d "$(pwd)/harness/dagproc/.roots.XXXXXX")"
  ROOTS_MAP="$(sh harness/lib/dagproc-roots.sh "$ROOTS")"
  RUST_DAGPROC_BUNDLE_ROOT_MAP="$ROOTS_MAP" \
  RUST_DAGPROC_CHILD="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml run --rm -T -i --no-deps -v $PWD/scripts:/scripts:ro -v $WORK:/work:rw --entrypoint python airflow-dag-processor /scripts/dagproc_child.py" \
  RUST_DAGPROC_WORKDIR="$WORK" \
  RUST_DAGPROC_CHILD_WORK=/work \
    target/debug/airflow-dagproc --num-runs 1 > /tmp/dagproc-priority.log 2>&1 || {
    tail -20 /tmp/dagproc-priority.log; exit 1; }
  grep -q "priority file(s)" /tmp/dagproc-priority.log || {
    echo "the native pass did not parse the priority file" >&2; exit 1; }
else
  $COMPOSE start airflow-dag-processor >/dev/null 2>&1 || true
  for _ in $(seq 1 90); do
    [ "$(psql_q "select count(*) from dag_priority_parsing_request")" = "1" ] && break
    sleep 2
  done
fi

echo "queue=$(psql_q "select coalesce(string_agg(bundle_name || '|' || relative_fileloc, ', ' order by bundle_name), '-') from dag_priority_parsing_request")"
echo "reparsed=$(psql_q "select (last_parsed_time > '$MARKER')::text from dag where dag_id = 'canary'")"
echo "versions=$(psql_q "select count(*) from dag_version where dag_id = 'canary'")"
echo "all_versions=$(psql_q "select count(*) from dag_version")"
echo "hash=$(psql_q "select dag_hash from serialized_dag where dag_id = 'canary'")"
