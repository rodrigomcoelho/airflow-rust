#!/usr/bin/env bash
# U3 gate, config half: the bundle specs (including the injected example bundles) and the file set
# each bundle contributes are exactly what the reference dag-processor persisted.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(pwd)/harness/dagproc"

psql_q() {
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null
}
child() {
  $COMPOSE run --rm -T --no-deps -v "$(pwd)/scripts:/scripts:ro" --entrypoint python \
    airflow-dag-processor /scripts/dagproc_child.py "$@" < /dev/null 2>/dev/null | tail -1
}

sh scripts/db-reset.sh >/dev/null

child --bundles > "$WORK/bundles.json"
psql_q "select json_agg(json_build_object('name', name, 'active', active, 'signed_url_template', signed_url_template, 'template_params', template_params) order by name)::text from dag_bundle" \
  > "$WORK/dag-bundle-rows.json"

# The same specs into a fresh schema: the rows must be identical and a stale bundle deactivated.
$COMPOSE exec -T postgres psql -U airflow -d postgres -X -q -v ON_ERROR_STOP=1 \
  -c "drop database if exists bundle_check" -c "create database bundle_check owner airflow" < /dev/null >/dev/null 2>&1
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN='postgresql+psycopg://airflow:airflow@localhost:15432/bundle_check' \
  target/debug/airflow db migrate > /tmp/bundle-migrate.log
DAGBUNDLE_DSN='postgresql://airflow:airflow@localhost:15432/bundle_check' BUNDLE_SPECS="$WORK/bundles.json" \
  cargo test --manifest-path crates/airflow-bundle/Cargo.toml --test sync_golden -- --ignored --nocapture \
  > /tmp/bundle-sync.log 2>&1 || { tail -20 /tmp/bundle-sync.log; exit 1; }
synced=$($COMPOSE exec -T postgres psql -U airflow -d bundle_check -X -q -A -t \
  -c "select json_agg(json_build_object('name', name, 'active', active, 'signed_url_template', signed_url_template, 'template_params', template_params) order by name)::text from dag_bundle where active" < /dev/null)
.venv/bin/python - "$WORK" "$synced" <<'PY'
import json
import sys

work, synced = sys.argv[1], json.loads(sys.argv[2])
expected = [row for row in json.load(open(f"{work}/dag-bundle-rows.json"))]
if synced != expected:
    print(f"SYNC MISMATCH: {synced} != {expected}")
    sys.exit(1)
print(f"sync: {len(synced)} active bundles match the seed")
PY

.venv/bin/python - "$WORK" <<'PY'
import json
import sys

work = sys.argv[1]
specs = json.load(open(f"{work}/bundles.json"))
rows = {row["name"]: row for row in json.load(open(f"{work}/dag-bundle-rows.json"))}
failures = []

for spec in specs:
    row = rows.get(spec["name"])
    if row is None:
        failures.append(f"bundle {spec['name']} is missing from dag_bundle")
        continue
    if row["active"] is not True:
        failures.append(f"bundle {spec['name']} is not active")
    if row["signed_url_template"] is not None or row["template_params"] != {}:
        failures.append(f"bundle {spec['name']} has a URL template: {row['signed_url_template']}")
    if not spec["classpath"].endswith("LocalDagBundle"):
        failures.append(f"bundle {spec['name']} is not local: {spec['classpath']}")

missing_rows = sorted(set(rows) - {spec["name"] for spec in specs})
if missing_rows:
    failures.append(f"dag_bundle has rows the config does not: {missing_rows}")

print(f"bundles: {len(specs)} specs, {len(rows)} rows")
for failure in failures:
    print(f"FAIL {failure}")
sys.exit(1 if failures else 0)
PY

for name in $(.venv/bin/python -c "import json;print(' '.join(s['name'] for s in json.load(open('$WORK/bundles.json'))))"); do
  path=$(.venv/bin/python -c "import json;print([s['path'] for s in json.load(open('$WORK/bundles.json')) if s['name']=='$name'][0])")
  child --discover "$path" > "$WORK/discover-$name.json"
done

psql_q "select json_agg(json_build_object('bundle_name', bundle_name, 'relative_fileloc', relative_fileloc) order by bundle_name, relative_fileloc)::text from (select distinct bundle_name, relative_fileloc from dag) files" \
  > "$WORK/dag-files.json"

.venv/bin/python - "$WORK" <<'PY'
import json
import sys

work = sys.argv[1]
expected = {(row["bundle_name"], row["relative_fileloc"]) for row in json.load(open(f"{work}/dag-files.json"))}
specs = {spec["name"]: spec["path"] for spec in json.load(open(f"{work}/bundles.json"))}
discovered = set()
import pathlib
for path in pathlib.Path(work).glob("discover-*.json"):
    name = path.stem.removeprefix("discover-")
    for relative in json.loads(path.read_text()):
        discovered.add((name, relative))

missing = sorted(expected - discovered)
extra = sorted(discovered - expected)
for bundle, relative in missing[:5]:
    print(f"MISSING {bundle}:{relative}")
print(f"discovery: {len(expected - set(missing))}/{len(expected)} files with DAGs found, {len(extra)} extra file(s) to verify")
json.dump(
    [
        {"file": f"{specs[bundle]}/{relative}", "bundle_path": specs[bundle], "bundle_name": bundle}
        for bundle, relative in extra
    ],
    open(f"{work}/extras-manifest.json", "w"),
)
sys.exit(1 if missing else 0)
PY

rm -rf "$WORK/extras"
$COMPOSE run --rm -T --no-deps -v "$(pwd)/scripts:/scripts:ro" -v "$WORK:/work:rw" --entrypoint python \
  airflow-dag-processor /scripts/dagproc_child.py --manifest /work/extras-manifest.json --out-dir /work/extras >/dev/null 2>&1

.venv/bin/python - "$WORK" <<'PY'
import json
import pathlib
import sys

out = pathlib.Path(sys.argv[1]) / "extras"
failed = 0
files = sorted(out.glob("*.json"))
for path in files:
    payload = json.loads(path.read_text())
    if payload.get("error") or payload["dags"] or payload.get("import_errors"):
        failed += 1
        print(f"EXTRA FILE HAS DAGS: {payload['fileloc']}")
print(f"extras: {len(files) - failed} discovered files correctly parse to no DAG")
sys.exit(1 if failed else 0)
PY
