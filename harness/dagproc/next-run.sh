#!/usr/bin/env bash
# U4 gate, second round: the parse child turns the stored document plus the reference run into the
# same `next_dagrun*` columns the reference dag-processor wrote.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(pwd)/harness/dagproc"

psql_q() {
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null
}

if [ ! -d "$WORK/out" ]; then
  echo "run harness/dagproc/parse.sh first (it produces the per-DAG documents)" >&2
  exit 1
fi

sh scripts/db-reset.sh >/dev/null
# The seed decides how many Dags a full parse must refresh (the reference image ships the count).
expected=$(psql_q "select count(*) from dag where not is_stale")

# The daemons are healthy before the dag-processor finishes its first cycle; wait for the rows.
for _ in $(seq 1 60); do
  fresh=$(psql_q "select count(*) from dag where last_parsed_time > now() - interval '2 minutes'")
  [ "$fresh" = "$expected" ] && break
  sleep 2
done
[ "${fresh:-0}" = "$expected" ] || { echo "dag-processor did not reparse (fresh=$fresh)" >&2; exit 1; }

psql_q "select json_agg(json_build_object(
  'dag_id', dag_id, 'timetable_type', timetable_type, 'timetable_summary', timetable_summary,
  'next_dagrun', next_dagrun, 'next_dagrun_data_interval_start', next_dagrun_data_interval_start,
  'next_dagrun_data_interval_end', next_dagrun_data_interval_end,
  'next_dagrun_create_after', next_dagrun_create_after,
  'next_dagrun_partition_key', next_dagrun_partition_key,
  'next_dagrun_partition_date', next_dagrun_partition_date))::text from dag" \
  > "$WORK/dag-next.json"

psql_q "select coalesce(json_agg(json_build_object('dag_id', dag_id, 'reference_run', run)), '[]')::text from (
  select distinct on (dag_id) dag_id, json_build_object(
    'run_after', run_after, 'data_interval_start', data_interval_start,
    'data_interval_end', data_interval_end, 'logical_date', logical_date,
    'partition_key', partition_key, 'partition_date', partition_date) run
  from dag_run where run_type in ('scheduled', 'backfill')
  order by dag_id, logical_date desc) latest" > "$WORK/reference-runs.json"

.venv/bin/python - "$WORK" <<'PY'
import json
import pathlib
import sys

work = pathlib.Path(sys.argv[1])
runs = {entry["dag_id"]: entry["reference_run"] for entry in json.loads((work / "reference-runs.json").read_text())}
manifest = []
for path in sorted((work / "out").glob("*.json")):
    for dag in json.loads(path.read_text()).get("dags", []):
        manifest.append({"dag_id": dag["dag_id"], "data": dag["data"], "reference_run": runs.get(dag["dag_id"])})
(work / "next-run-manifest.json").write_text(json.dumps(manifest))
print(f"next-run: {len(manifest)} documents, {sum(1 for entry in manifest if entry['reference_run'])} with a reference run")
PY

rm -rf "$WORK/next"
$COMPOSE run --rm -T --no-deps \
  -v "$(pwd)/scripts:/scripts:ro" \
  -v "$WORK:/work:rw" \
  --entrypoint python airflow-dag-processor \
  /scripts/dagproc_child.py --manifest /work/next-run-manifest.json --out-dir /work/next --next-runs >/dev/null

.venv/bin/python harness/dagproc/compare-next.py "$WORK/dag-next.json" "$WORK/next"
