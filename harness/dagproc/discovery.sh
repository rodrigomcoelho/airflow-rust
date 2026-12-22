#!/usr/bin/env bash
# D2 discovery A/B: the Rust walk produces the same file list as `dagproc_child.py --discover`
# for the corpus and the fixture trees (safe-mode sniff, `.pyc`/`__pycache__`, `.airflowignore` in
# glob and regexp syntax).
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(mktemp -d "$(pwd)/harness/dagproc/.discovery.XXXXXX")"
cleanup() { rm -rf "$WORK"; }
trap cleanup EXIT

write_markers() {
  local path="$1"
  mkdir -p "$(dirname "$path")"
  printf 'from airflow import DAG\n' > "$path"
}

PLAIN="$WORK/plain"
write_markers "$PLAIN/dag_one.py"
write_markers "$PLAIN/nested/deep.py"
write_markers "$PLAIN/__pycache__/cached.py"
write_markers "$PLAIN/both.py"
write_markers "$PLAIN/both.pyc"
write_markers "$PLAIN/sourceless.pyc"
write_markers "$PLAIN/case.pyc"
write_markers "$PLAIN/Case.py"
write_markers "$PLAIN/asset_job.py"
printf '# airflow asset\n' > "$PLAIN/asset_job.py"
printf 'print("no markers")\n' > "$PLAIN/helper.py"
printf 'from airflow import DAG\n' > "$PLAIN/notes.txt"

GLOB="$WORK/glob"
write_markers "$GLOB/keep.py"
write_markers "$GLOB/helper.py"
write_markers "$GLOB/root_only.py"
write_markers "$GLOB/sub/drop.py"
write_markers "$GLOB/sub/keep.py"
write_markers "$GLOB/skip/inside.py"
write_markers "$GLOB/deep/a/b.py"
write_markers "$GLOB/nested.py"
cat > "$GLOB/.airflowignore" <<'EOF'
# comment
helper.py
/root_only.py
sub/*.py
!sub/keep.py
skip/
EOF
cat > "$GLOB/sub/.airflowignore" <<'EOF'
keep.py
EOF

REGEXP="$WORK/regexp"
write_markers "$REGEXP/good.py"
write_markers "$REGEXP/bad_one.py"
write_markers "$REGEXP/sub/bad_two.py"
write_markers "$REGEXP/sub/ok.py"
cat > "$REGEXP/.airflowignore" <<'EOF'
^bad_.*\.py$
sub/.*\.py
[invalid
EOF

compare() {
  local name="$1" root="$2" safe_mode="$3" syntax="$4"
  local py="$WORK/$name.py.json" rs="$WORK/$name.rs.json"
  $COMPOSE run --rm -T --no-deps \
    -v "$root:/tree:ro" \
    -v "$(pwd)/scripts:/scripts:ro" \
    -e "AIRFLOW__CORE__DAG_DISCOVERY_SAFE_MODE=$safe_mode" \
    -e "AIRFLOW__CORE__DAG_IGNORE_FILE_SYNTAX=$syntax" \
    --entrypoint python airflow-dag-processor /scripts/dagproc_child.py --discover /tree 2>/dev/null \
    < /dev/null | tail -1 > "$py"
  rm -f "$rs"
  DISCOVER_ROOT="$root" DISCOVER_OUT="$rs" DISCOVER_SAFE_MODE="$safe_mode" DISCOVER_SYNTAX="$syntax" \
    cargo test --quiet --manifest-path crates/airflow-bundle/Cargo.toml --test discover_golden \
      -- --ignored --nocapture >/dev/null 2>&1 || {
      echo "rust discovery failed for $name" >&2
      exit 1
    }
  .venv/bin/python - "$py" "$rs" "$name" <<'PY'
import json
import sys

py_path, rs_path, name = sys.argv[1:4]
py = sorted(json.load(open(py_path)))
rs = json.load(open(rs_path))
if py != rs:
    print(f"DISCOVERY MISMATCH {name}")
    print("  python:", py)
    print("  rust:  ", rs)
    sys.exit(1)
print(f"discovery {name}: {len(rs)} files match")
PY
}

compare plain-safe "$PLAIN" 1 glob
compare plain-unsafe "$PLAIN" 0 glob
compare glob-ignore "$GLOB" 1 glob
compare regexp-ignore "$REGEXP" 1 regexp

# A/B on a copy of the real configured corpus (seed DAGs + example bundles in the image).
$COMPOSE run --rm -T --no-deps -v "$(pwd)/scripts:/scripts:ro" \
  --entrypoint python airflow-dag-processor /scripts/dagproc_child.py --bundles 2>/dev/null \
  < /dev/null | tail -1 > "$WORK/bundles.json"
mkdir -p "$WORK/corpus"
.venv/bin/python - "$WORK/bundles.json" <<'PY' > "$WORK/corpus.list"
import json,sys
for spec in json.load(open(sys.argv[1])):
    print(spec["name"], spec["path"])
PY
while read -r name path; do
  [ -n "$name" ] || continue
  dest="$WORK/corpus/$name"
  mkdir -p "$dest"
  if [ "$name" = "dags-folder" ] || [ "$path" = "/opt/airflow/dags" ]; then
    cp -R "$(pwd)/dags/." "$dest/"
  else
    docker run --rm --entrypoint tar "${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.1}" \
      -cf - -C "$path" . 2>/dev/null < /dev/null | tar -xf - -C "$dest"
  fi
done < "$WORK/corpus.list"

while read -r name path; do
  [ -n "$name" ] || continue
  compare "corpus-$name" "$WORK/corpus/$name" 1 glob
done < "$WORK/corpus.list"
