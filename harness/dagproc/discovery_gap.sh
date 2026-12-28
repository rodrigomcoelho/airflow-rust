#!/usr/bin/env bash
# D3/B gate: ZIP archives and configured Dag importers match Apache Airflow 3.4.1 (DB A/B over
# add/edit/member-removal/archive-removal), with native archive change detection, error isolation
# (listing error/timeout/pool down) and a built-in-importer spawn counter.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
ROOT="$(pwd)"
WORK="$(mktemp -d "$ROOT/harness/dagproc/.discovery-gap.XXXXXX")"
SCRATCH="discovery_gap_check"
DB_PORT="${AIRFLOW_DB_PORT:-15432}"
PG_URL_REF="postgresql+psycopg://airflow:airflow@postgres/$SCRATCH"
PG_URL_HOST="postgresql+psycopg://airflow:airflow@localhost:$DB_PORT/$SCRATCH"
BUNDLE_NAMES="'mixed','importers_global','importers_bundle','importers_failing'"
NATIVE_PID=""

psql_admin() {
  $COMPOSE exec -T postgres psql -U airflow -d postgres -X -q -v ON_ERROR_STOP=1 -c "$1" < /dev/null
}
psql_scratch() {
  $COMPOSE exec -T postgres psql -U airflow -d "$SCRATCH" -X -q -A -t -c "$1" < /dev/null
}
reset_scratch() {
  psql_admin "select pg_terminate_backend(pid) from pg_stat_activity where datname = '$SCRATCH' and pid <> pg_backend_pid()" >/dev/null 2>&1 || true
  psql_admin "drop database if exists $SCRATCH" >/dev/null
  psql_admin "create database $SCRATCH owner airflow template seed_template" >/dev/null
}
cleanup() {
  if [ -n "$NATIVE_PID" ]; then
    kill "$NATIVE_PID" 2>/dev/null || true
    wait "$NATIVE_PID" 2>/dev/null || true
  fi
  docker ps -q --filter "name=airflow-original-airflow-dag-processor-run" | xargs -r docker kill >/dev/null 2>&1 || true
  psql_admin "select pg_terminate_backend(pid) from pg_stat_activity where datname = '$SCRATCH' and pid <> pg_backend_pid()" >/dev/null 2>&1 || true
  psql_admin "drop database if exists $SCRATCH" >/dev/null 2>&1 || true
  rm -rf "$WORK"
}
trap cleanup EXIT

mkdir -p "$WORK/fixture" "$WORK/pyc_src" "$WORK/work"
cat > "$WORK/fixture/fixture_importers.py" <<'PY'
from __future__ import annotations

import time
from datetime import datetime
from pathlib import Path

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG
from airflow.sdk.importers.base import (
    AbstractDagImporter,
    DagImportError,
    DagImportResult,
    DagSourceCode,
    find_file_dag_definitions,
    get_file_suffix,
)
from airflow.sdk.importers.python_importer import PythonDagImporter


def _dag(dag_id: str, description: str):
    with DAG(
        dag_id=dag_id,
        schedule=None,
        start_date=datetime(2026, 1, 1),
        catchup=False,
        description=description,
    ) as dag:
        EmptyOperator(task_id="task")
    return dag


class TextDagImporter(AbstractDagImporter):
    supported_extensions = [".txtdag"]

    def can_handle(self, definition):
        return get_file_suffix(definition) == ".txtdag"

    def list_dag_definitions(self, bundle, *, safe_mode=True):
        for definition in find_file_dag_definitions(Path(bundle.path), self.supported_extensions):
            if definition.path.name == "skip.txtdag":
                continue
            yield definition

    def import_definition(self, definition, bundle):
        result = DagImportResult(definition=definition)
        text = definition.read_text()
        if "error=1" in text:
            result.errors.append(
                DagImportError(
                    source_reference=repr(definition),
                    message="bad dag definition",
                    error_type="import",
                )
            )
            return result
        dag_id = next(
            line.split("=", 1)[1] for line in text.splitlines() if line.startswith("dag_id=")
        )
        description = f"{type(self).__name__}:{definition.get_relative_loc(Path(bundle.path))}"
        result.dags.append(_dag(dag_id, description))
        return result

    def get_source_code(self, definition, dag_id=None):
        return DagSourceCode(source_code=definition.read_text(), language="text")


class BundleTextDagImporter(TextDagImporter):
    def __init__(self, suffix: str = "_bundle", **kwargs):
        super().__init__()
        self.suffix = suffix

    def import_definition(self, definition, bundle):
        result = super().import_definition(definition, bundle)
        for dag in result.dags:
            dag.description = f"{dag.description}{self.suffix}"
        return result


class MarkedPythonImporter(PythonDagImporter):
    def import_definition(self, definition, bundle):
        result = super().import_definition(definition, bundle)
        for dag in result.dags:
            dag.description = f"{dag.description or ''} [bundle-importer]"
        return result


class FailingImporter(TextDagImporter):
    def list_dag_definitions(self, bundle, *, safe_mode=True):
        root = Path(bundle.path)
        if (root / "raise_listing").exists():
            raise RuntimeError("listing boom")
        if (root / "sleep_listing").exists():
            time.sleep(30)
        yield from super().list_dag_definitions(bundle, safe_mode=safe_mode)


def reject_second(file_path, zip_file=None):
    path = Path(str(file_path))
    if path.name == "second.py":
        return False
    data = path.read_bytes().lower()
    return b"airflow" in data and (b"dag" in data or b"asset" in data)
PY

cat > "$WORK/pyc_src/v1.py" <<'PY'
from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

with DAG(
    dag_id="zip_pyc",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    description="pyc v1",
):
    EmptyOperator(task_id="task")
PY
cat > "$WORK/pyc_src/v2.py" <<'PY'
from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

with DAG(
    dag_id="zip_pyc",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    description="pyc v2",
):
    EmptyOperator(task_id="task")
PY
# The image's own user cannot write into a directory of the host user on Linux.
docker run --rm --user "$(id -u):0" -v "$WORK/pyc_src:/src:rw" --entrypoint python3.13 "${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.1}" -c \
  'import py_compile; [py_compile.compile(f"/src/{v}.py", cfile=f"/src/{v}.pyc", doraise=True) for v in ("v1", "v2")]' >/dev/null

cat > "$WORK/build_fixture.py" <<'PY'
from __future__ import annotations

import sys
import zipfile
from pathlib import Path

WORK = Path(sys.argv[1])
CMD = sys.argv[2]


def single_dag(dag_id: str, description: str) -> str:
    return f'''from datetime import datetime
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

with DAG(
    dag_id="{dag_id}",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    description="{description}",
):
    EmptyOperator(task_id="task")
'''


def asset_dag(marker: str) -> str:
    return f'''from datetime import datetime
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Asset, DAG

with DAG(
    dag_id="zip_asset",
    schedule=[Asset("zip_asset_dataset")],
    start_date=datetime(2026, 1, 1),
    catchup=False,
    description="zip asset {marker}",
):
    EmptyOperator(task_id="task")
'''


def plain_source(marker: str) -> str:
    return f'''from datetime import datetime
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

for dag_id, description in [
    ("mixed_plain_a", "plain a {marker}"),
    ("mixed_plain_b", "plain b {marker}"),
]:
    with DAG(
        dag_id=dag_id,
        schedule=None,
        start_date=datetime(2026, 1, 1),
        catchup=False,
        description=description,
    ):
        EmptyOperator(task_id="task")
'''


HELPER_PY = "print('no dag markers here')\n"


def write_plain(path: Path, marker: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(plain_source(marker))


def write_archive(path: Path, variant: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    marker = "initial" if variant == "initial" else "edited"
    members = [
        ("good.py", single_dag("zip_good", f"zip good {marker}")),
        ("asset.py", asset_dag(marker)),
        ("helper.py", HELPER_PY),
        ("__pycache__/cache.py", single_dag("zip_cache", "cached")),
        ("__MACOSX/._good.py", single_dag("zip_macos", "macos")),
        ("../escape.py", single_dag("zip_escape", "escape")),
        ("empty/", ""),
    ]
    if variant in ("initial", "edited"):
        members.insert(1, ("sub/second.py", single_dag("zip_second", f"zip second {marker}")))
    if variant in ("third", "no_second"):
        members.append(("third.py", single_dag("zip_third", "zip third")))
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, content in members:
            archive.writestr(name, content)


def write_pyc_zip(path: Path, variant: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.write(WORK / "pyc_src" / f"{variant}.pyc", "mod.pyc")


def write_unreadable_zip(path: Path, member: str, *, method: int | None = None, encrypted: bool = False) -> None:
    with zipfile.ZipFile(path, "w", zipfile.ZIP_STORED) as archive:
        archive.writestr(member, single_dag("unreadable_dag", "unreadable"))
    data = bytearray(path.read_bytes())
    for signature, flags_offset, method_offset in (
        (b"PK\x03\x04", 6, 8),
        (b"PK\x01\x02", 8, 10),
    ):
        index = data.find(signature)
        if index < 0:
            raise SystemExit(f"missing zip header signature {signature!r}")
        if encrypted:
            data[index + flags_offset] |= 1
        if method is not None:
            data[index + method_offset : index + method_offset + 2] = method.to_bytes(2, "little")
    path.write_bytes(data)


def write_importers(root: Path, state: str) -> None:
    global_dir = root / "importers_global"
    global_dir.mkdir(parents=True, exist_ok=True)
    (global_dir / "alpha.txtdag").write_text("dag_id=global_alpha\ntext alpha\n")
    (global_dir / "beta.txtdag").write_text("dag_id=global_beta\ntext beta\n")
    (global_dir / "skip.txtdag").write_text("dag_id=global_skipped\ntext skipped\n")
    (global_dir / "bad.txtdag").write_text("error=1\n")
    (global_dir / "normal.py").write_text(single_dag("global_plain", "plain importer dag"))
    gamma = global_dir / "gamma.txtdag"
    if state in ("add", "remove_member", "remove_archive"):
        gamma.write_text("dag_id=global_gamma\ntext gamma\n")
    elif gamma.exists():
        gamma.unlink()

    bundle_dir = root / "importers_bundle"
    bundle_dir.mkdir(parents=True, exist_ok=True)
    (bundle_dir / "alpha.txtdag").write_text("dag_id=bundle_alpha\ntext alpha\n")
    (bundle_dir / "skip.txtdag").write_text("dag_id=bundle_skipped\ntext skipped\n")
    (bundle_dir / "plain.py").write_text(single_dag("bundle_plain", "plain importer dag"))

    failing_dir = root / "importers_failing"
    failing_dir.mkdir(parents=True, exist_ok=True)
    for marker in ("raise_listing", "sleep_listing"):
        if (failing_dir / marker).exists():
            (failing_dir / marker).unlink()
    (failing_dir / "ok.txtdag").write_text("dag_id=failing_ok\ntext ok\n")


def build(root: Path, state: str) -> None:
    mixed = root / "mixed"
    mixed.mkdir(parents=True, exist_ok=True)
    marker = "initial" if state in ("initial", "edit_pyc") else "edited"
    write_plain(mixed / "plain.py", marker)
    (mixed / "helper.py").write_text(HELPER_PY)
    (mixed / ".airflowignore").write_text("ignored.py\nignored.zip\n")
    (mixed / "ignored.py").write_text(single_dag("mixed_ignored", "ignored"))
    with zipfile.ZipFile(mixed / "ignored.zip", "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("ignored.py", single_dag("ignored_zip_dag", "ignored zip"))
    (mixed / "broken.zip").write_bytes(b"not a zip")
    write_unreadable_zip(mixed / "bad_method.zip", "bad_method.py", method=99)
    write_unreadable_zip(mixed / "encrypted.zip", "secret.py", encrypted=True)
    added = mixed / "added.py"
    if state in ("add", "remove_member", "remove_archive"):
        added.write_text(single_dag("mixed_added", "added"))
    elif added.exists():
        added.unlink()
    write_pyc_zip(mixed / "pyc.zip", "v1" if state == "initial" else "v2")
    archive_path = mixed / "archive.zip"
    if state == "remove_archive":
        if archive_path.exists():
            archive_path.unlink()
    else:
        variant = {
            "initial": "initial",
            "edit_pyc": "initial",
            "edit_plain_zip": "edited",
            "truncate_archive": "edited",
            "add": "third",
            "remove_member": "no_second",
        }[state]
        write_archive(archive_path, variant)
        if state == "truncate_archive":
            archive_path.write_bytes(archive_path.read_bytes()[:100])
    write_importers(root, state)


if CMD == "build":
    build(Path(sys.argv[3]), sys.argv[4])
elif CMD == "pyc":
    write_pyc_zip(Path(sys.argv[3]), sys.argv[4])
elif CMD == "archive":
    write_archive(Path(sys.argv[3]), sys.argv[4])
elif CMD == "plain":
    write_plain(Path(sys.argv[3]), sys.argv[4])
else:
    raise SystemExit(f"unknown command {CMD}")
PY

cat > "$WORK/runtime.py" <<'PY'
from __future__ import annotations

import json
import sys
from pathlib import Path

WORK = Path(sys.argv[1])


def load(prefix: str) -> dict:
    return {
        "dag": json.loads(Path(f"{prefix}-dag.json").read_text()),
        "code": json.loads(Path(f"{prefix}-code.json").read_text()),
        "serialized": json.loads(Path(f"{prefix}-serialized.json").read_text()),
        "errors": json.loads(Path(f"{prefix}-errors.json").read_text()),
    }


def by_id(rows: list[dict]) -> dict[str, dict]:
    return {row["dag_id"]: row for row in rows}


def check_state(state: str) -> dict:
    raw = load(str(WORK / f"ref-{state}"))
    dags = by_id(raw["dag"])
    codes = by_id(raw["code"])
    errors = {(row["bundle_name"], row["filename"]) for row in raw["errors"]}
    required = {
        "mixed_plain_a",
        "mixed_plain_b",
        "zip_asset",
        "zip_pyc",
        "global_alpha",
        "global_beta",
        "global_plain",
        "bundle_alpha",
        "bundle_plain",
        "failing_ok",
    }
    if state != "remove_archive":
        required.add("zip_good")
    if state in ("initial", "edit_pyc", "edit_plain_zip"):
        required.add("zip_second")
    if state in ("add", "remove_member"):
        required |= {"zip_third", "mixed_added", "global_gamma"}
    if state == "remove_archive":
        required |= {"zip_good", "zip_second", "zip_third", "mixed_added", "global_gamma"}
    missing = sorted(d for d in required if d not in dags)
    if missing:
        raise SystemExit(f"{state}: missing dags {missing}")
    forbidden = {
        "mixed_ignored",
        "ignored_zip_dag",
        "zip_escape",
        "zip_escape_two",
        "zip_cache",
        "zip_macos",
    }
    leaked = sorted(d for d in forbidden if d in dags)
    if leaked:
        raise SystemExit(f"{state}: imported forbidden dags {leaked}")
    if state == "truncate_archive":
        # 3.4.1 lists an unreadable archive as one definition, so its members are deactivated.
        assert ("mixed", "archive.zip") in errors, sorted(errors)
        assert dags["zip_good"]["is_stale"] and dags["zip_asset"]["is_stale"], dags
    if state != "remove_archive":
        assert dags["zip_good"]["relative_fileloc"] == "archive.zip/good.py", dags["zip_good"]
        assert dags["zip_good"]["fileloc"] == "/fixture/mixed/archive.zip/good.py", dags["zip_good"]
        assert dags["zip_asset"]["relative_fileloc"] == "archive.zip/asset.py", dags["zip_asset"]
        assert dags["zip_asset"]["fileloc"] == "/fixture/mixed/archive.zip/asset.py", dags["zip_asset"]
    if state in ("initial", "edit_pyc", "edit_plain_zip"):
        assert dags["zip_second"]["relative_fileloc"] == "archive.zip/sub/second.py", dags["zip_second"]
    if state in ("add", "remove_member"):
        assert dags["zip_third"]["relative_fileloc"] == "archive.zip/third.py", dags["zip_third"]
    if ("mixed", "broken.zip") not in errors:
        raise SystemExit(f"{state}: missing broken.zip import error: {sorted(errors)}")
    if ("mixed", "bad_method.zip/bad_method.py") not in errors:
        raise SystemExit(f"{state}: missing bad_method import error: {sorted(errors)}")
    if ("mixed", "encrypted.zip/secret.py") not in errors:
        raise SystemExit(f"{state}: missing encrypted import error: {sorted(errors)}")
    if ("importers_global", "bad.txtdag") not in errors:
        raise SystemExit(f"{state}: missing bad.txtdag import error: {sorted(errors)}")
    if ("importers_global", "skip.txtdag") in errors or ("importers_bundle", "skip.txtdag") in errors:
        raise SystemExit(f"{state}: skip.txtdag should not be listed")
    text_sources = {
        "global_alpha": ("importers_global", "alpha.txtdag"),
        "global_beta": ("importers_global", "beta.txtdag"),
        "bundle_alpha": ("importers_bundle", "alpha.txtdag"),
        "failing_ok": ("importers_failing", "ok.txtdag"),
    }
    for dag_id, (bundle, filename) in text_sources.items():
        if codes[dag_id]["language"] != "text":
            raise SystemExit(f"{state}: {dag_id} language {codes[dag_id]['language']!r}")
        expected = (WORK / "fixture" / bundle / filename).read_text()
        if codes[dag_id]["source_code"] != expected:
            raise SystemExit(f"{state}: {dag_id} source_code mismatch")
    if "BundleTextDagImporter" not in dags["bundle_alpha"]["description"]:
        raise SystemExit(f"{state}: bundle importer precedence failed: {dags['bundle_alpha']['description']}")
    if "[bundle-importer]" not in dags["bundle_plain"]["description"]:
        raise SystemExit(f"{state}: bundle .py importer override failed: {dags['bundle_plain']['description']}")
    if "bundle-importer" in dags["global_plain"]["description"]:
        raise SystemExit(f"{state}: bundle importer leaked into another bundle")
    if dags["zip_pyc"]["description"] != ("pyc v1" if state == "initial" else "pyc v2"):
        raise SystemExit(f"{state}: zip_pyc description {dags['zip_pyc']['description']!r}")
    if state in ("remove_member", "remove_archive") and not dags["zip_second"]["is_stale"]:
        raise SystemExit(f"{state}: zip_second should be stale")
    if state == "remove_member" and dags["zip_asset"]["is_stale"]:
        raise SystemExit(f"{state}: zip_asset should stay live")
    if state == "remove_archive":
        for dag_id in ("zip_good", "zip_asset", "zip_third"):
            if not dags[dag_id]["is_stale"]:
                raise SystemExit(f"{state}: {dag_id} should be stale")
        for dag_id in ("mixed_plain_a", "mixed_plain_b", "zip_pyc"):
            if dags[dag_id]["is_stale"]:
                raise SystemExit(f"{state}: {dag_id} should stay live")
    if state == "initial":
        source = (WORK / "fixture" / "mixed" / "plain.py").read_text()
        for dag_id in ("mixed_plain_a", "mixed_plain_b"):
            if codes[dag_id]["source_code"] != source:
                raise SystemExit(f"{state}: {dag_id} lost plain source")
    return raw


if sys.argv[2] == "check":
    state = sys.argv[3]
    ref = check_state(state)
    if state == "edit_pyc":
        initial = load(str(WORK / "ref-initial"))
        old = by_id(initial["serialized"])["zip_pyc"]["dag_hash"]
        new = by_id(ref["serialized"])["zip_pyc"]["dag_hash"]
        if old == new:
            raise SystemExit("edit_pyc: hash did not change")
        for dag_id in ("zip_good", "zip_asset", "mixed_plain_a", "mixed_plain_b"):
            if by_id(ref["serialized"])[dag_id]["dag_hash"] != by_id(initial["serialized"])[dag_id]["dag_hash"]:
                raise SystemExit(f"edit_pyc: {dag_id} should not change")
    if state == "edit_plain_zip":
        previous = load(str(WORK / "ref-edit_pyc"))
        for dag_id in ("zip_good", "zip_asset", "mixed_plain_a", "mixed_plain_b"):
            if by_id(ref["serialized"])[dag_id]["dag_hash"] == by_id(previous["serialized"])[dag_id]["dag_hash"]:
                raise SystemExit(f"edit_plain_zip: {dag_id} hash did not change")
    print(f"state {state}: {len(ref['dag'])} dags, {len(ref['code'])} codes, {len(ref['errors'])} errors")
elif sys.argv[2] == "compare":
    state = sys.argv[3]
    ref = load(str(WORK / f"ref-{state}"))
    native = load(str(WORK / f"native-{state}"))
    for key in ("dag", "code", "serialized", "errors"):
        if ref[key] != native[key]:
            print(f"DB MISMATCH {state} {key}")
            print("reference:", json.dumps(ref[key], indent=1, sort_keys=True)[:4000])
            print("native:   ", json.dumps(native[key], indent=1, sort_keys=True)[:4000])
            raise SystemExit(1)
    print(f"A/B {state}: dag/dag_code/serialized_dag/import_error match reference")
PY

.venv/bin/python - <<'PY' "$WORK"
import json, sys
from pathlib import Path
work = Path(sys.argv[1])
bundles = [
    {"name": "mixed", "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle", "kwargs": {"path": "/fixture/mixed"}},
    {"name": "importers_global", "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle", "kwargs": {"path": "/fixture/importers_global"}},
    {"name": "importers_bundle", "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle", "kwargs": {"path": "/fixture/importers_bundle"}, "importers": [
        {"classpath": "fixture_importers.BundleTextDagImporter", "extensions": [".txtdag"], "kwargs": {"suffix": "_bundle"}},
        {"classpath": "fixture_importers.MarkedPythonImporter", "extensions": [".py"]},
    ]},
    {"name": "importers_failing", "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle", "kwargs": {"path": "/fixture/importers_failing"}, "importers": [
        {"classpath": "fixture_importers.FailingImporter", "extensions": [".txtdag"]},
    ]},
]
(work / "bundles.json").write_text(json.dumps(bundles))
(work / "bundles-builtin.json").write_text(json.dumps(bundles[:1]))
(work / "root-map.json").write_text(json.dumps({"/fixture": str(work / "fixture")}))
PY
BUNDLES="$(cat "$WORK/bundles.json")"
BUNDLES_BUILTIN="$(cat "$WORK/bundles-builtin.json")"
GLOBAL_IMPORTERS='["fixture_importers.TextDagImporter"]'
ROOT_MAP="$(cat "$WORK/root-map.json")"
export BUNDLES BUNDLES_BUILTIN GLOBAL_IMPORTERS ROOT_MAP WORK ROOT PG_URL_REF PG_URL_HOST

cat > "$WORK/child-wrapper.sh" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
printf 'spawn\n' >> "$WORK/spawns.log"
if [ -f "$WORK/pool_down" ]; then
  exit 3
fi
callable_opt=""
if [ -n "${CUSTOM_CALLABLE:-}" ]; then
  callable_opt="-e AIRFLOW__CORE__MIGHT_CONTAIN_DAG_CALLABLE=$CUSTOM_CALLABLE"
fi
exec docker compose -p airflow-original -f "$ROOT/compose.reference.yaml" -f "$ROOT/compose.harness.yaml" \
  run --rm -T -i --no-deps \
  -v "$ROOT/scripts:/scripts:ro" \
  -v "$WORK:/work:rw" \
  -v "$WORK/fixture:/fixture:rw" \
  -v "$ROOT/harness/dagproc/fixtures:/probe:ro" \
  -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="$PG_URL_REF" \
  -e AIRFLOW__CORE__LOAD_EXAMPLES=false \
  -e AIRFLOW__CORE__MIN_SERIALIZED_DAG_UPDATE_INTERVAL=0 \
  -e AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST="${CHILD_BUNDLES:-$BUNDLES}" \
  -e AIRFLOW__DAG_PROCESSOR__DAG_IMPORTER_CONFIGS="$GLOBAL_IMPORTERS" \
  -e USER=airflow -e LOGNAME=airflow \
  -e PYTHONPATH=/fixture \
  $callable_opt \
  --entrypoint python airflow-dag-processor /probe/mode_probe_child.py "$@"
SH
chmod +x "$WORK/child-wrapper.sh"

run_reference() {
  local log="$1"
  if ! $COMPOSE run --rm -T --no-deps \
    -v "$WORK/fixture:/fixture:ro" \
    -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="$PG_URL_REF" \
    -e AIRFLOW__CORE__LOAD_EXAMPLES=false \
    -e AIRFLOW__CORE__MIN_SERIALIZED_DAG_UPDATE_INTERVAL=0 \
    -e AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST="$BUNDLES" \
    -e AIRFLOW__DAG_PROCESSOR__DAG_IMPORTER_CONFIGS="$GLOBAL_IMPORTERS" \
    -e USER=airflow -e LOGNAME=airflow \
    -e PYTHONPATH=/fixture \
    --entrypoint airflow airflow-dag-processor dag-processor -n 1 > "$log" 2>&1; then
    tail -40 "$log" >&2
    exit 1
  fi
}

run_native_once() {
  local log="$1"
  rm -rf "$WORK/work" "$WORK/spawns.log" "$WORK/modes.log" "$WORK/pool_down"
  mkdir -p "$WORK/work"
  if ! env \
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="$PG_URL_HOST" \
    AIRFLOW__CORE__LOAD_EXAMPLES=false \
    AIRFLOW__CORE__MIN_SERIALIZED_DAG_UPDATE_INTERVAL=0 \
    AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST="$BUNDLES" \
    AIRFLOW__DAG_PROCESSOR__DAG_IMPORTER_CONFIGS="$GLOBAL_IMPORTERS" \
    RUST_DAGPROC_BUNDLE_ROOT_MAP="$ROOT_MAP" \
    RUST_DAGPROC_CHILD="$WORK/child-wrapper.sh" \
    RUST_DAGPROC_WORKDIR="$WORK/work" \
    RUST_DAGPROC_CHILD_WORK=/work/work \
    target/debug/airflow-dagproc --num-runs 1 > "$log" 2>&1; then
    tail -40 "$log" >&2
    exit 1
  fi
}

dump_db() {
  local prefix="$1"
  psql_scratch "select coalesce(json_agg(json_build_object('dag_id',dag_id,'bundle_name',bundle_name,'fileloc',fileloc,'relative_fileloc',relative_fileloc,'is_stale',is_stale,'has_import_errors',has_import_errors,'description',description) order by dag_id),'[]')::text from dag where bundle_name in ($BUNDLE_NAMES)" > "$prefix-dag.json"
  psql_scratch "select coalesce(json_agg(json_build_object('dag_id',dag_id,'fileloc',fileloc,'language',language,'source_code',source_code) order by dag_id),'[]')::text from dag_code where dag_id in (select dag_id from dag where bundle_name in ($BUNDLE_NAMES))" > "$prefix-code.json"
  psql_scratch "select coalesce(json_agg(json_build_object('dag_id',dag_id,'dag_hash',dag_hash) order by dag_id),'[]')::text from serialized_dag where dag_id in (select dag_id from dag where bundle_name in ($BUNDLE_NAMES))" > "$prefix-serialized.json"
  psql_scratch "select coalesce(json_agg(json_build_object('bundle_name',bundle_name,'filename',filename,'source_reference',source_reference,'stacktrace',stacktrace) order by bundle_name, filename),'[]')::text from import_error where bundle_name in ($BUNDLE_NAMES)" > "$prefix-errors.json"
}

wait_sql() {
  local sql="$1" expected="$2" label="$3" timeout="${4:-25}"
  local attempts=$(( timeout * 4 ))
  for _ in $(seq 1 "$attempts"); do
    local got
    got="$(psql_scratch "$sql" | tr -d '\r\n')"
    if [ "$got" = "$expected" ]; then
      return 0
    fi
    sleep 0.25
  done
  echo "TIMEOUT $label: got '$(psql_scratch "$sql")' expected '$expected'" >&2
  return 1
}
wait_log() {
  local pattern="$1" timeout="${2:-25}" label="$3"
  local attempts=$(( timeout * 4 ))
  for _ in $(seq 1 "$attempts"); do
    grep -q "$pattern" "$WORK/daemon.log" 2>/dev/null && return 0
    if [ -n "$NATIVE_PID" ] && ! kill -0 "$NATIVE_PID" 2>/dev/null; then
      echo "daemon exited while waiting for $label" >&2
      tail -40 "$WORK/daemon.log" >&2
      return 1
    fi
    sleep 0.25
  done
  echo "TIMEOUT log $label: $pattern" >&2
  tail -40 "$WORK/daemon.log" >&2
  return 1
}
wait_log_count() {
  local pattern="$1" before="$2" timeout="${3:-25}" label="$4"
  local attempts=$(( timeout * 4 ))
  for _ in $(seq 1 "$attempts"); do
    local count
    count="$(grep -c "$pattern" "$WORK/daemon.log" 2>/dev/null || true)"
    if [ "${count:-0}" -gt "$before" ]; then
      return 0
    fi
    sleep 0.25
  done
  echo "TIMEOUT log count $label: $pattern before=$before" >&2
  tail -40 "$WORK/daemon.log" >&2
  return 1
}

# A/B every lifecycle state on a retained DB: reference lifecycle first, then native, then compare.
STATES="initial edit_pyc edit_plain_zip truncate_archive add remove_member remove_archive"
reset_scratch
for state in $STATES; do
  .venv/bin/python "$WORK/build_fixture.py" "$WORK" build "$WORK/fixture" "$state"
  run_reference "$WORK/ref-$state.log"
  dump_db "$WORK/ref-$state"
  .venv/bin/python "$WORK/runtime.py" "$WORK" check "$state"
done
reset_scratch
for state in $STATES; do
  .venv/bin/python "$WORK/build_fixture.py" "$WORK" build "$WORK/fixture" "$state"
  run_native_once "$WORK/native-$state.log"
  dump_db "$WORK/native-$state"
done
for state in $STATES; do
  .venv/bin/python "$WORK/runtime.py" "$WORK" compare "$state"
done

# Native incremental change detection on the archive and on its .pyc-only edit.
.venv/bin/python "$WORK/build_fixture.py" "$WORK" build "$WORK/fixture" initial
reset_scratch
rm -rf "$WORK/work" "$WORK/spawns.log" "$WORK/modes.log" "$WORK/pool_down"
mkdir -p "$WORK/work"
env \
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="$PG_URL_HOST" \
  AIRFLOW__CORE__LOAD_EXAMPLES=false \
  AIRFLOW__CORE__MIN_SERIALIZED_DAG_UPDATE_INTERVAL=0 \
  AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST="$BUNDLES" \
  AIRFLOW__DAG_PROCESSOR__DAG_IMPORTER_CONFIGS="$GLOBAL_IMPORTERS" \
  AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL=2 \
  AIRFLOW__DAG_PROCESSOR__MIN_FILE_PROCESS_INTERVAL=3600 \
  AIRFLOW__DAG_PROCESSOR__DAG_FILE_PROCESSOR_TIMEOUT=12 \
  AIRFLOW__SCHEDULER__PARSING_CLEANUP_INTERVAL=3600 \
  RUST_DAGPROC_BUNDLE_ROOT_MAP="$ROOT_MAP" \
  RUST_DAGPROC_CHILD="$WORK/child-wrapper.sh" \
  RUST_DAGPROC_WORKDIR="$WORK/work" \
  RUST_DAGPROC_CHILD_WORK=/work/work \
  target/debug/airflow-dagproc > "$WORK/daemon.log" 2>&1 &
NATIVE_PID=$!

wait_sql "select count(*) from dag where bundle_name in ($BUNDLE_NAMES) and not is_stale" 12 initial 60
wait_sql "select count(*) from dag where dag_id='failing_ok' and not is_stale" 1 failing 15
echo "daemon initial parse: 12 live dags"

# A ZIP caught mid-copy (unreadable directory): the parse child records one archive import error,
# and the next listing (REFRESH_INTERVAL) deactivates the members, as 3.4.1 does (A/B state
# truncate_archive). Their serialized rows and asset references stay, and they come back.
asset_expression_before="$(psql_scratch "select asset_expression::text from dag where dag_id='zip_asset'")"
asset_hash_before="$(psql_scratch "select dag_hash from serialized_dag where dag_id='zip_asset'")"
case "$asset_expression_before" in
  *zip_asset_dataset*) ;;
  *) echo "zip_asset has no asset expression: $asset_expression_before" >&2; exit 1 ;;
esac
cp "$WORK/fixture/mixed/archive.zip" "$WORK/archive.zip.full"
.venv/bin/python - "$WORK/fixture/mixed/archive.zip" <<'PY'
import pathlib
import sys

path = pathlib.Path(sys.argv[1])
data = path.read_bytes()
path.write_bytes(data[:100])
PY
wait_sql "select count(*) from import_error where bundle_name='mixed' and filename='archive.zip'" 1 "archive-truncated-error" 20
wait_sql "select count(*) from dag where bundle_name='mixed' and dag_id in ('zip_good','zip_asset') and is_stale and not has_import_errors" 2 "archive-truncated-members-stale" 20
asset_expression_after="$(psql_scratch "select asset_expression::text from dag where dag_id='zip_asset'")"
asset_hash_after="$(psql_scratch "select dag_hash from serialized_dag where dag_id='zip_asset'")"
[ "$asset_expression_after" = "$asset_expression_before" ] || {
  echo "asset_expression lost while archive truncated" >&2
  exit 1
}
[ "$asset_hash_after" = "$asset_hash_before" ] || {
  echo "serialized_dag changed while archive truncated" >&2
  exit 1
}
cp "$WORK/archive.zip.full" "$WORK/fixture/mixed/archive.zip"
wait_sql "select count(*) from import_error where bundle_name='mixed' and filename='archive.zip'" 0 "archive-restored" 20
wait_sql "select count(*) from dag where bundle_name='mixed' and dag_id in ('zip_good','zip_asset') and not is_stale" 2 "archive-restored-live" 20
echo "archive truncated: members stale until restored, asset references survived, import error only on archive"

old_pyc_hash="$(psql_scratch "select dag_hash from serialized_dag where dag_id='zip_pyc'")"
.venv/bin/python "$WORK/build_fixture.py" "$WORK" pyc "$WORK/fixture/mixed/pyc.zip" v2
wait_sql "select description from dag where dag_id='zip_pyc'" "pyc v2" "archive-pyc-edit" 20
new_pyc_hash="$(psql_scratch "select dag_hash from serialized_dag where dag_id='zip_pyc'")"
[ "$old_pyc_hash" != "$new_pyc_hash" ] || { echo "pyc-only archive edit did not change hash" >&2; exit 1; }
echo "archive pyc-only edit: hash changed"

old_good_hash="$(psql_scratch "select dag_hash from serialized_dag where dag_id='zip_good'")"
.venv/bin/python "$WORK/build_fixture.py" "$WORK" archive "$WORK/fixture/mixed/archive.zip" edited
wait_sql "select description from dag where dag_id='zip_good'" "zip good edited" "archive-edit" 20
new_good_hash="$(psql_scratch "select dag_hash from serialized_dag where dag_id='zip_good'")"
[ "$old_good_hash" != "$new_good_hash" ] || { echo "archive edit did not change hash" >&2; exit 1; }
echo "archive edit: hash changed"

.venv/bin/python "$WORK/build_fixture.py" "$WORK" archive "$WORK/fixture/mixed/archive.zip" third
wait_sql "select count(*) from dag where dag_id='zip_third' and not is_stale" 1 "archive-add-member" 20
echo "archive member add: new dag parsed"

.venv/bin/python "$WORK/build_fixture.py" "$WORK" archive "$WORK/fixture/mixed/archive.zip" no_second
wait_sql "select is_stale::text from dag where dag_id='zip_second'" true "archive-remove-member" 20
echo "archive member removal: old dag stale"
rm -f "$WORK/fixture/mixed/archive.zip"
wait_sql "select count(*) from dag where bundle_name='mixed' and dag_id in ('zip_good','zip_third') and is_stale" 2 "archive-remove" 20
wait_sql "select count(*) from dag where dag_id in ('mixed_plain_a','mixed_plain_b') and not is_stale" 2 "plain-after-archive-remove" 15
echo "archive removal: archive dags stale, plain dags live"

# A new custom-importer file is picked up when the listing refreshes; Rust still detects edits.
cat > "$WORK/fixture/importers_global/delta.txtdag" <<'EOF'
dag_id=global_delta
text delta
EOF
wait_sql "select count(*) from dag where dag_id='global_delta' and not is_stale" 1 "custom-importer-add" 20
echo "custom importer add: new definition parsed"

# Custom importer listing error must not stale its bundle's Dags; other bundles keep updating.
: > "$WORK/fixture/importers_failing/raise_listing"
wait_log "bundle importers_failing scan failed" 20 "listing-error"
.venv/bin/python "$WORK/build_fixture.py" "$WORK" plain "$WORK/fixture/mixed/plain.py" "failure edit"
wait_sql "select description from dag where dag_id='mixed_plain_a'" "plain a failure edit" "edit-while-listing-failed" 25
wait_sql "select count(*) from dag where dag_id='failing_ok' and not is_stale" 1 "failing-not-stale" 10
sleep 2
wait_sql "select count(*) from dag where dag_id='failing_ok' and not is_stale" 1 "failing-still-not-stale" 10
rm -f "$WORK/fixture/importers_failing/raise_listing"
wait_log "bundle importers_failing scan recovered" 25 "listing-recovered"
echo "listing error: no stale, other bundle edited, recovered"

# A listing timeout (the importer sleeps longer than the child timeout) keeps Dags live too.
recovered_before="$(grep -c "bundle importers_failing scan recovered" "$WORK/daemon.log" || true)"
: > "$WORK/fixture/importers_failing/sleep_listing"
wait_log_count "bundle importers_failing scan failed" "$(grep -c "bundle importers_failing scan failed" "$WORK/daemon.log" || true)" 40 "listing-timeout"
wait_sql "select count(*) from dag where dag_id='failing_ok' and not is_stale" 1 "timeout-not-stale" 10
rm -f "$WORK/fixture/importers_failing/sleep_listing"
wait_log_count "bundle importers_failing scan recovered" "$recovered_before" 40 "timeout-recovered"
echo "listing timeout: no stale, recovered"

# Pool down while listing: keep specs/Dags and recover after the pool returns.
: > "$WORK/pool_down"
docker ps -q --filter "name=airflow-original-airflow-dag-processor-run" | xargs -r docker kill >/dev/null 2>&1 || true
wait_log "bundle list failed" 20 "pool-down"
sleep 2
wait_sql "select count(*) from dag where dag_id in ('failing_ok','global_plain','mixed_plain_a') and not is_stale" 3 "pool-down-not-stale" 10
rm -f "$WORK/pool_down"
.venv/bin/python "$WORK/build_fixture.py" "$WORK" plain "$WORK/fixture/mixed/plain.py" "after pool down"
wait_sql "select description from dag where dag_id='mixed_plain_a'" "plain a after pool down" "pool-down-recovered" 40
wait_sql "select count(*) from dag where dag_id='failing_ok' and not is_stale" 1 "pool-down-failing-live" 10
echo "pool down: no stale, recovered"

kill "$NATIVE_PID" 2>/dev/null || true
wait "$NATIVE_PID" 2>/dev/null || true
NATIVE_PID=""

# Built-in importers only: no Python for discovery, no new spawn on the idle second pass.
.venv/bin/python "$WORK/build_fixture.py" "$WORK" build "$WORK/fixture" initial
reset_scratch
rm -rf "$WORK/work" "$WORK/spawns.log" "$WORK/modes.log" "$WORK/pool_down"
mkdir -p "$WORK/work"
started="$(.venv/bin/python -c 'import time; print(time.time())')"
env \
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="$PG_URL_HOST" \
  AIRFLOW__CORE__LOAD_EXAMPLES=false \
  AIRFLOW__CORE__MIN_SERIALIZED_DAG_UPDATE_INTERVAL=0 \
  AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST="$BUNDLES_BUILTIN" \
  GLOBAL_IMPORTERS="" \
  AIRFLOW__DAG_PROCESSOR__PARSING_PROCESSES=1 \
  AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL=1 \
  AIRFLOW__DAG_PROCESSOR__MIN_FILE_PROCESS_INTERVAL=3600 \
  RUST_DAGPROC_BUNDLE_ROOT_MAP="$ROOT_MAP" \
  RUST_DAGPROC_CHILD="$WORK/child-wrapper.sh" \
  RUST_DAGPROC_WORKDIR="$WORK/work" \
  RUST_DAGPROC_CHILD_WORK=/work/work \
  CHILD_BUNDLES="$BUNDLES_BUILTIN" \
  target/debug/airflow-dagproc --num-runs 2 > "$WORK/builtin.log" 2>&1 || {
  tail -40 "$WORK/builtin.log" >&2
  exit 1
}
elapsed="$(.venv/bin/python -c "import time; print(f'{time.time() - $started:.2f}')")"
spawns="$(wc -l < "$WORK/spawns.log" | tr -d ' ')"
[ "$spawns" = "1" ] || { echo "built-in importers spawned $spawns Python children (expected 1)" >&2; exit 1; }
if grep -qE '^(list_definitions|discover)$' "$WORK/modes.log"; then
  echo "built-in importers spawned Python discovery" >&2
  cat "$WORK/modes.log" >&2
  exit 1
fi
grep -qx parse "$WORK/modes.log" || { echo "parse request missing" >&2; exit 1; }
wait_sql "select count(*) from dag where bundle_name='mixed' and not is_stale" 6 "builtin-parsed" 10
echo "built-in importers: 1 spawn for parse, 0 discovery requests, 2 runs in ${elapsed}s"

# Built-in importers only, one long-running daemon: an archive that turns unreadable after it was
# listed deactivates its members, as 3.4.1 does.
.venv/bin/python "$WORK/build_fixture.py" "$WORK" build "$WORK/fixture" initial
reset_scratch
for state in initial truncate_archive; do
  .venv/bin/python "$WORK/build_fixture.py" "$WORK" build "$WORK/fixture" "$state"
  BUNDLES="$BUNDLES_BUILTIN" GLOBAL_IMPORTERS="" run_reference "$WORK/ref-builtin-$state.log"
done
dump_db "$WORK/ref-builtin_truncate"
.venv/bin/python "$WORK/build_fixture.py" "$WORK" build "$WORK/fixture" initial
reset_scratch
rm -rf "$WORK/work" "$WORK/spawns.log" "$WORK/modes.log" "$WORK/pool_down"
mkdir -p "$WORK/work"
env \
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="$PG_URL_HOST" \
  AIRFLOW__CORE__LOAD_EXAMPLES=false \
  AIRFLOW__CORE__MIN_SERIALIZED_DAG_UPDATE_INTERVAL=0 \
  AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST="$BUNDLES_BUILTIN" \
  GLOBAL_IMPORTERS="" \
  AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL=1 \
  AIRFLOW__DAG_PROCESSOR__MIN_FILE_PROCESS_INTERVAL=3600 \
  RUST_DAGPROC_BUNDLE_ROOT_MAP="$ROOT_MAP" \
  RUST_DAGPROC_CHILD="$WORK/child-wrapper.sh" \
  RUST_DAGPROC_WORKDIR="$WORK/work" \
  RUST_DAGPROC_CHILD_WORK=/work/work \
  CHILD_BUNDLES="$BUNDLES_BUILTIN" \
  target/debug/airflow-dagproc > "$WORK/daemon.log" 2>&1 &
NATIVE_PID=$!
wait_sql "select count(*) from dag where bundle_name='mixed' and not is_stale" 6 "builtin-daemon-initial" 60
.venv/bin/python "$WORK/build_fixture.py" "$WORK" build "$WORK/fixture" truncate_archive
wait_sql "select count(*) from import_error where bundle_name='mixed' and filename='archive.zip'" 1 "builtin-truncated-error" 30
wait_sql "select description from dag where dag_id='zip_pyc'" "pyc v2" "builtin-truncated-pyc" 30
wait_sql "select description from dag where dag_id='mixed_plain_a'" "plain a edited" "builtin-truncated-plain" 30
wait_sql "select count(*) from dag where bundle_name='mixed' and dag_id in ('zip_good','zip_asset','zip_second') and is_stale" 3 "builtin-truncated-members-stale" 30
dump_db "$WORK/native-builtin_truncate"
.venv/bin/python "$WORK/runtime.py" "$WORK" compare builtin_truncate
kill "$NATIVE_PID" 2>/dev/null || true
wait "$NATIVE_PID" 2>/dev/null || true
NATIVE_PID=""

# Custom might_contain_dag_callable decides archive members too (Python listing path).
.venv/bin/python "$WORK/build_fixture.py" "$WORK" build "$WORK/fixture" initial
reset_scratch
rm -rf "$WORK/work" "$WORK/spawns.log" "$WORK/modes.log" "$WORK/pool_down"
mkdir -p "$WORK/work"
env \
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="$PG_URL_HOST" \
  AIRFLOW__CORE__LOAD_EXAMPLES=false \
  AIRFLOW__CORE__MIN_SERIALIZED_DAG_UPDATE_INTERVAL=0 \
  AIRFLOW__CORE__MIGHT_CONTAIN_DAG_CALLABLE=fixture_importers.reject_second \
  AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST="$BUNDLES_BUILTIN" \
  GLOBAL_IMPORTERS="" \
  CUSTOM_CALLABLE=fixture_importers.reject_second \
  RUST_DAGPROC_BUNDLE_ROOT_MAP="$ROOT_MAP" \
  RUST_DAGPROC_CHILD="$WORK/child-wrapper.sh" \
  RUST_DAGPROC_WORKDIR="$WORK/work" \
  RUST_DAGPROC_CHILD_WORK=/work/work \
  CHILD_BUNDLES="$BUNDLES_BUILTIN" \
  target/debug/airflow-dagproc --num-runs 1 > "$WORK/callable.log" 2>&1 || {
  tail -40 "$WORK/callable.log" >&2
  exit 1
}
wait_sql "select count(*) from dag where bundle_name='mixed' and not is_stale" 5 "callable-parsed" 10
wait_sql "select count(*) from dag where dag_id='zip_second'" 0 "callable-rejected-member" 5
grep -qx discover "$WORK/modes.log" || { echo "custom callable did not use Python listing" >&2; exit 1; }
if grep -qx list_definitions "$WORK/modes.log"; then
  echo "custom callable took the wrong listing path" >&2
  exit 1
fi
echo "custom callable: rejected archive member, kept other members"

echo "discovery_gap: zip + custom importers match 3.4.1; incremental/error isolation passed"
