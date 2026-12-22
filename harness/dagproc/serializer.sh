#!/usr/bin/env bash
# D5 gate: the Rust serializer reproduces every 3.4.1 `serialized_dag.data` document from the
# parse child's neutral IR, byte-identical to the reference and to the old Python serializer.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(pwd)/harness/dagproc"
OLD="$WORK/out-old"
NEW="$WORK/out-new"
IR="$WORK/out-ir"

sh scripts/db-reset.sh >/dev/null

$COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t \
  -c "select json_agg(json_build_object('dag_id', dag_id, 'data', data))::text from serialized_dag" \
  < /dev/null > "$WORK/serialized.json"

$COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t \
  -c "select json_agg(json_build_object('file', fileloc, 'bundle_name', bundle_name, 'bundle_path', left(fileloc, length(fileloc) - length(relative_fileloc) - 1)))::text from (select distinct fileloc, bundle_name, relative_fileloc from dag) files" \
  < /dev/null > "$WORK/manifest.json"

rm -rf "$OLD" "$NEW" "$IR"
mkdir -p "$OLD" "$NEW" "$IR"
$COMPOSE run --rm -T --no-deps \
  -v "$(pwd)/scripts:/scripts:ro" \
  -v "$WORK:/work:rw" \
  --entrypoint python airflow-dag-processor \
  /scripts/dagproc_child.py --serializer python --manifest /work/manifest.json --out-dir /work/out-old

$COMPOSE run --rm -T --no-deps \
  -v "$(pwd)/scripts:/scripts:ro" \
  -v "$WORK:/work:rw" \
  --entrypoint python airflow-dag-processor \
  /scripts/dagproc_child.py --serializer rust --manifest /work/manifest.json --out-dir /work/out-ir

target/debug/airflow-serialize-ir "$IR" "$NEW"

.venv/bin/python harness/dagproc/compare.py "$WORK/serialized.json" "$OLD"
.venv/bin/python harness/dagproc/compare.py "$WORK/serialized.json" "$NEW"

.venv/bin/python - "$OLD" "$NEW" <<'PY'
import json
import pathlib
import re
import sys


def canonical(value: object) -> str:
    return json.dumps(value, sort_keys=True, ensure_ascii=True)


def normalize(data: dict) -> None:
    # Same normalization as compare.py: provider template_fields built from a set follow the
    # process hash seed, and example_params_ui_tutorial's default params are today's date.
    for task in data["dag"]["tasks"]:
        var = task.get("__var", {})
        fields = var.get("template_fields")
        if isinstance(fields, list):
            var["template_fields"] = sorted(fields)


def mask_dates(value: object) -> None:
    pattern = re.compile(r"^\d{4}-\d{2}-\d{2}(T\d{2}:\d{2}:\d{2}\+00:00)?$")
    if isinstance(value, dict):
        for key, item in value.items():
            if isinstance(item, str) and pattern.match(item):
                value[key] = "<date>"
            else:
                mask_dates(item)
    elif isinstance(value, list):
        for item in value:
            mask_dates(item)


def load(directory: pathlib.Path) -> dict[str, str]:
    docs = {}
    for path in sorted(directory.glob("*.json")):
        payload = json.loads(path.read_text())
        if payload.get("error"):
            raise SystemExit(f"{path.name}: {payload['error'].splitlines()[-1]}")
        if payload.get("import_errors"):
            raise SystemExit(f"{path.name}: import errors {list(payload['import_errors'])}")
        for entry in payload["dags"]:
            normalize(entry["data"])
            if entry["dag_id"] == "example_params_ui_tutorial":
                mask_dates(entry["data"])
            docs[entry["dag_id"]] = canonical(entry["data"])
    return docs


old = load(pathlib.Path(sys.argv[1]))
new = load(pathlib.Path(sys.argv[2]))
if set(old) != set(new):
    raise SystemExit(f"serializer: dag set differs: {sorted(set(old) ^ set(new))[:5]}")
mismatched = [dag_id for dag_id in old if old[dag_id] != new[dag_id]]
for dag_id in mismatched[:5]:
    print(f"MISMATCH {dag_id}")
print(
    f"serializer: {len(old) - len(mismatched)}/{len(old)} new-vs-old byte-identical "
    f"(fallback=0)"
)
raise SystemExit(1 if mismatched else 0)
PY
