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

# Several requests in flight, the way the manager sends them: each reply carries its id, a hung
# or crashing file costs only itself, and the fast file is answered first.
request() {
  printf '{"mode": "parse", "id": %s, "file": "/probe/%s", "bundle_path": "/probe", "bundle_name": "dags-folder", "timeout": %s}\n' "$1" "$2" "$3"
}
{
  request 0 hanging_import.py 5
  request 1 crashing_import.py 50
  request 2 pool_side_effect_a.py 50
  printf '{"mode": "shutdown"}\n'
} > "$WORK/stream.jsonl"

$COMPOSE run --rm -T -i --no-deps \
  -v "$(pwd)/scripts:/scripts:ro" \
  -v "$(pwd)/harness/dagproc/fixtures:/probe:ro" \
  --entrypoint python3.13 airflow-dag-processor /scripts/dagproc_child.py --pool \
  < "$WORK/stream.jsonl" > "$WORK/stream-replies.jsonl"

.venv/bin/python - "$WORK" <<'PY'
import json
import pathlib
import sys

lines = (pathlib.Path(sys.argv[1]) / "stream-replies.jsonl").read_text().splitlines()
replies = [json.loads(line) for line in lines if line.strip()][1:]
assert all(reply["ok"] for reply in replies), replies
order = [reply["id"] for reply in replies]
assert sorted(order) == [0, 1, 2] and order[-1] == 0, order
by_id = {reply["id"]: reply["result"] for reply in replies}
assert "DagBag import timeout" in by_id[0]["import_errors"]["hanging_import.py"], by_id[0]
assert "exited with status" in by_id[1]["error"], by_id[1]
assert [dag["dag_id"] for dag in by_id[2]["dags"]] == ["pool_side_effect_a"], by_id[2]
print("pool: 3 requests side by side; hung and crashed files cost only themselves")
PY
