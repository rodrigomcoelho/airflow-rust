#!/usr/bin/env bash
# U4/D4 gate, second round: built-in `next_dagrun*` columns are computed natively by
# `airflow-dagproc`, only the plugin timetable Dag invokes the Python timetable child, and the
# six columns still match the reference dag-processor.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(pwd)/harness/dagproc"
psql_q() {
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null
}
next_columns="json_agg(json_build_object(
  'dag_id', dag_id, 'timetable_type', timetable_type, 'timetable_summary', timetable_summary,
  'next_dagrun', next_dagrun, 'next_dagrun_data_interval_start', next_dagrun_data_interval_start,
  'next_dagrun_data_interval_end', next_dagrun_data_interval_end,
  'next_dagrun_create_after', next_dagrun_create_after,
  'next_dagrun_partition_key', next_dagrun_partition_key,
  'next_dagrun_partition_date', next_dagrun_partition_date))::text from dag"

sh scripts/db-reset.sh >/dev/null

# The daemons are healthy before the dag-processor finishes its first cycle; wait for every
# non-stale Dag to be freshly parsed (the corpus count follows the installed provider examples).
fresh=0
previous=-1
total=0
for _ in $(seq 1 120); do
  total=$(psql_q "select count(*) from dag where is_stale = false")
  fresh=$(psql_q "select count(*) from dag where is_stale = false and last_parsed_time > now() - interval '2 minutes'")
  if [ "${fresh:-0}" = "${total:-0}" ] && [ "${fresh:-0}" -ge 122 ] && [ "$fresh" = "$previous" ]; then break; fi
  previous=$fresh
  sleep 2
done
[ "${fresh:-0}" = "${total:-0}" ] && [ "${fresh:-0}" -ge 122 ] || {
  echo "dag-processor did not reparse (fresh=$fresh total=$total)" >&2
  exit 1
}

restore_processor() { [ -n "${ROOTS:-}" ] && rm -rf "$ROOTS"; $COMPOSE start airflow-dag-processor airflow-scheduler >/dev/null 2>&1 || true; }
trap restore_processor EXIT
$COMPOSE stop airflow-scheduler >/dev/null

psql_q "select $next_columns" > "$WORK/dag-next.json"
$COMPOSE stop airflow-dag-processor >/dev/null

# Wrap the child so every invocation is recorded and the next-run manifest can be inspected.
CHILD="$WORK/next-child.sh"
cat > "$CHILD" <<EOF
#!/usr/bin/env bash
set -euo pipefail
printf '%s\n' "\$*" >> "$WORK/next-child-calls.log"
exec $COMPOSE run --rm -T --no-deps \\
  -v "$(pwd)/scripts:/scripts:ro" -v "$WORK:/work:rw" \\
  --entrypoint python airflow-dag-processor /scripts/dagproc_child.py "\$@"
EOF
chmod +x "$CHILD"
rm -f "$WORK/next-child-calls.log" "$WORK/next-manifest.json"
rm -rf "$WORK/next" "$WORK/parse"

ROOTS="$(mktemp -d "$WORK/.roots.XXXXXX")"
ROOTS_MAP="$(sh harness/lib/dagproc-roots.sh "$ROOTS")"
RUST_DAGPROC_BUNDLE_ROOT_MAP="$ROOTS_MAP" \
RUST_DAGPROC_CHILD="$CHILD" \
RUST_DAGPROC_WORKDIR="$WORK" \
RUST_DAGPROC_CHILD_WORK=/work \
  target/debug/airflow-dagproc --num-runs 1 > /tmp/dagproc-next-run.log 2>&1 || {
  tail -20 /tmp/dagproc-next-run.log
  exit 1
}

psql_q "select $next_columns" > "$WORK/dag-next-native.json"
$COMPOSE start airflow-dag-processor airflow-scheduler >/dev/null 2>&1
rm -rf "$ROOTS"
ROOTS=""
trap - EXIT

.venv/bin/python - "$WORK" <<'PY'
import json
import pathlib
import sys

work = pathlib.Path(sys.argv[1])
manifests = sorted((work / "next").glob("*/*-manifest.json"))
if len(manifests) != 1:
    raise SystemExit(f"expected one next-runs manifest, got {manifests}")
manifest = json.loads(manifests[0].read_text())
ids = [entry["dag_id"] for entry in manifest]
if ids != ["example_workday_timetable"]:
    raise SystemExit(f"next-run child manifest should contain only the plugin Dag, got {ids}")
calls = (work / "next-child-calls.log").read_text().splitlines()
next_calls = [call for call in calls if "--next-runs" in call]
if len(next_calls) != 1:
    raise SystemExit(f"expected one next-runs child invocation, got {len(next_calls)}: {calls}")
print(f"next-run child: {len(ids)} plugin dag (example_workday_timetable), built-ins native")
PY

.venv/bin/python harness/dagproc/compare-next.py "$WORK/dag-next.json" "$WORK/dag-next-native.json"
