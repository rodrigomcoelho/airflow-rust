#!/usr/bin/env bash
# U4 gate: the Python parse child reproduces every `serialized_dag.data` the reference wrote.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(pwd)/harness/dagproc"
OUT="$WORK/out"

sh scripts/db-reset.sh >/dev/null

$COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t \
  -c "select json_agg(json_build_object('dag_id', dag_id, 'data', data))::text from serialized_dag" \
  < /dev/null > "$WORK/serialized.json"

$COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t \
  -c "select json_agg(json_build_object('file', fileloc, 'bundle_name', bundle_name, 'bundle_path', left(fileloc, length(fileloc) - length(relative_fileloc) - 1)))::text from (select distinct fileloc, bundle_name, relative_fileloc from dag) files" \
  < /dev/null > "$WORK/manifest.json"

rm -rf "$OUT"
mkdir -p "$OUT"
$COMPOSE run --rm -T --no-deps \
  -v "$(pwd)/scripts:/scripts:ro" \
  -v "$WORK:/work:rw" \
  --entrypoint python airflow-dag-processor \
  /scripts/dagproc_child.py --manifest /work/manifest.json --out-dir /work/out

.venv/bin/python harness/dagproc/compare.py "$WORK/serialized.json" "$OUT"
