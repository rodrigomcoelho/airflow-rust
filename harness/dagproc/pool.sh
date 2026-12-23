#!/usr/bin/env bash
# D1 pool gate: one warm Python worker answers two sequential parse requests, and a module-level
# side effect in the first Dag file does not survive into the second parse.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(mktemp -d "$(pwd)/harness/dagproc/.pool.XXXXXX")"
cleanup() {
  rm -rf "$WORK"
}
trap cleanup EXIT

cat > "$WORK/manifest-a.json" <<'JSON'
[{"file": "/probe/pool_side_effect_a.py", "bundle_path": "/probe", "bundle_name": "dags-folder"}]
JSON
cat > "$WORK/manifest-b.json" <<'JSON'
[{"file": "/probe/pool_side_effect_b.py", "bundle_path": "/probe", "bundle_name": "dags-folder"}]
JSON
cat > "$WORK/timeout-manifest.json" <<'JSON'
[
  {"file": "/probe/hanging_import.py", "bundle_path": "/probe", "bundle_name": "dags-folder"},
  {"file": "/probe/pool_side_effect_a.py", "bundle_path": "/probe", "bundle_name": "dags-folder"}
]
JSON
cat > "$WORK/requests.jsonl" <<'JSON'
{"mode": "parse", "manifest": "/work/manifest-a.json", "out_dir": "/work/a", "timeout": 50}
{"mode": "parse", "manifest": "/work/manifest-b.json", "out_dir": "/work/b", "timeout": 50}
{"mode": "parse", "manifest": "/work/timeout-manifest.json", "out_dir": "/work/timeout", "timeout": 2, "guard": 30}
{"mode": "shutdown"}
JSON

$COMPOSE run --rm -T -i --no-deps \
  -v "$(pwd)/scripts:/scripts:ro" \
  -v "$(pwd)/harness/dagproc/fixtures:/probe:ro" \
  -v "$WORK:/work:rw" \
  --entrypoint python3.13 airflow-dag-processor /scripts/dagproc_child.py --pool \
  < "$WORK/requests.jsonl" > "$WORK/replies.jsonl"

.venv/bin/python - "$WORK" <<'PY'
import json
import pathlib
import sys

work = pathlib.Path(sys.argv[1])
replies = [json.loads(line) for line in (work / "replies.jsonl").read_text().splitlines() if line.strip()]
assert replies[0] == {"ok": True, "ready": True}, replies
replies = replies[1:]
assert len(replies) == 3, replies
assert all(reply == {"ok": True, "failures": 0} for reply in replies), replies
for name, dag_id in (("a", "pool_side_effect_a"), ("b", "pool_side_effect_b")):
    payload = json.loads((work / name / "0.json").read_text())
    assert not payload.get("error"), payload
    assert not payload.get("import_errors"), payload
    dags = [dag["dag_id"] for dag in payload["dags"]]
    assert dags == [dag_id], (name, dags)
timed_out = json.loads((work / "timeout" / "0.json").read_text())
assert not timed_out["dags"], timed_out
assert list(timed_out["import_errors"]) == ["hanging_import.py"], timed_out
error = timed_out["import_errors"]["hanging_import.py"]
assert "AirflowTaskTimeout" in error and "DagBag import timeout" in error, error
assert "after 2.0s" in error, error
survivor = json.loads((work / "timeout" / "1.json").read_text())
assert not survivor.get("error") and not survivor.get("import_errors"), survivor
assert [dag["dag_id"] for dag in survivor["dags"]] == ["pool_side_effect_a"], survivor
print("pool: 1 worker served 2 parses; module state isolated; timed-out file killed and batch continued")
PY
