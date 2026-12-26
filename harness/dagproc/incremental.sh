#!/usr/bin/env bash
# D2 gate: incremental mtime/hash reparse and fast change pickup for the native dag-processor,
# including priority wake (`PUT /parseDagFile`) and the poll fallback when no NOTIFY is sent.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(mktemp -d "$(pwd)/harness/dagproc/.incremental.XXXXXX")"
PROBE="dags/incremental_probe.py"
ADDED="dags/incremental_added.py"
NATIVE_PID=""
cleanup() {
  if [ -n "$NATIVE_PID" ]; then
    kill "$NATIVE_PID" 2>/dev/null || true
    wait "$NATIVE_PID" 2>/dev/null || true
  fi
  kill_own target/debug/airflow-dagproc
  kill_own target/debug/run-original-stack
  docker ps -q --filter "name=airflow-original-airflow-dag-processor-run" \
    | xargs -r docker stop >/dev/null 2>&1 || true
  rm -f "$PROBE" "$ADDED"
  rm -rf "$WORK"
  $COMPOSE start airflow-dag-processor >/dev/null 2>&1 || true
}
trap cleanup EXIT

PG="$($COMPOSE ps -q postgres)"
psql_q() { docker exec "$PG" psql -U airflow -d airflow -X -q -A -t -c "$1"; }

cat > "$WORK/measure.py" <<'PY'
import subprocess
import sys
import time

pg, sql, expected, timeout = sys.argv[1], sys.argv[2], sys.argv[3], float(sys.argv[4])
start = time.monotonic()
out = None
while time.monotonic() - start < timeout:
    out = subprocess.run(
        ["docker", "exec", pg, "psql", "-U", "airflow", "-d", "airflow", "-X", "-q", "-A", "-t",
         "-c", sql],
        capture_output=True,
        text=True,
    )
    if out.returncode == 0 and out.stdout.strip() == expected:
        print(f"{time.monotonic() - start:.3f}")
        sys.exit(0)
    time.sleep(0.05)
print(
    f"TIMEOUT after {timeout}s (got {out.stdout.strip() if out else None!r}, "
    f"err {out.stderr.strip()[:200] if out else None!r})",
    file=sys.stderr,
)
sys.exit(1)
PY

measure() {
  local sql="$1" expected="$2" label="$3" timeout="${4:-15}"
  local seconds
  seconds="$(.venv/bin/python "$WORK/measure.py" "$PG" "$sql" "$expected" "$timeout")"
  echo "$label=${seconds}s"
  .venv/bin/python - "$seconds" "$label" <<'PY'
import sys
seconds, label = float(sys.argv[1]), sys.argv[2]
if seconds >= 10:
    raise SystemExit(f"{label} took {seconds}s (expected under 10s)")
PY
}

write_probe() {
  local description="$1"
  cat > "$PROBE" <<PY
from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

with DAG(
    dag_id="incremental_probe",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    description="$description",
):
    EmptyOperator(task_id="probe")
PY
}

write_added() {
  cat > "$ADDED" <<'PY'
from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

with DAG(
    dag_id="incremental_added",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    description="incremental added probe",
):
    EmptyOperator(task_id="probe")
PY
}

probe_hash() {
  psql_q "select dag_hash from serialized_dag where dag_id = 'incremental_probe'"
}

# Seed the reference stack with the probe file so the initial corpus is identical.
write_probe "revision 0"
rm -f "$ADDED"
sh scripts/db-reset.sh >/dev/null
# DAGPROC_REFERENCE_WAIT is in seconds: a loaded machine needs more than the default three minutes.
for _ in $(seq 1 "${DAGPROC_REFERENCE_WAIT:-180}"); do
  [ "$(psql_q "select count(*) from dag where dag_id = 'incremental_probe' and not is_stale")" = "1" ] && break
  sleep 1
done
[ "$(psql_q "select count(*) from dag where dag_id = 'incremental_probe' and not is_stale")" = "1" ] || {
  echo "the reference stack did not parse incremental_probe" >&2
  psql_q "select dag_id || ' stale=' || is_stale || ' parsed=' || coalesce(last_parsed_time::text, 'never')
             from dag where dag_id = 'incremental_probe'" >&2
  psql_q "select 'dags=' || count(*) || ' fresh=' || count(*) filter (where last_parsed_time > now() - interval '3 minutes')
             from dag where is_stale = false" >&2
  exit 1
}
$COMPOSE stop airflow-dag-processor >/dev/null

ROOTS="$WORK/roots"
ROOTS_MAP="$(sh harness/lib/dagproc-roots.sh "$ROOTS")"
RUST_DAGPROC_BUNDLE_ROOT_MAP="$ROOTS_MAP" \
RUST_DAGPROC_CHILD="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml run --rm -T -i --no-deps -v $PWD/scripts:/scripts:ro -v $PWD/harness/dagproc/fixtures:/probe:ro -v $WORK:/work:rw --entrypoint python airflow-dag-processor /probe/mode_probe_child.py" \
RUST_DAGPROC_WORKDIR="$WORK" \
RUST_DAGPROC_CHILD_WORK=/work \
RUST_DAGPROC_INCREMENTAL=1 \
AIRFLOW__SCHEDULER__PARSING_CLEANUP_INTERVAL=1 \
AIRFLOW__CORE__MIN_SERIALIZED_DAG_UPDATE_INTERVAL=0 \
AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL=2 \
AIRFLOW__DAG_PROCESSOR__MIN_FILE_PROCESS_INTERVAL=3600 \
  target/debug/airflow-dagproc > /tmp/dagproc-incremental.log 2>&1 &
NATIVE_PID=$!

for _ in $(seq 1 600); do
  if grep -q "file(s) parsed in" /tmp/dagproc-incremental.log 2>/dev/null; then break; fi
  kill -0 "$NATIVE_PID" 2>/dev/null || { tail -30 /tmp/dagproc-incremental.log >&2; exit 1; }
  sleep 0.5
done
grep -q "file(s) parsed in" /tmp/dagproc-incremental.log || {
  echo "the native dag-processor did not finish its first pass" >&2
  tail -30 /tmp/dagproc-incremental.log >&2
  exit 1
}
sleep 1
echo "initial=parsed"

# Modify (three normal writes), then an atomic write-and-rename preserving mtime and size.
previous="$(probe_hash)"
for revision in 1 2 3; do
  write_probe "revision $revision"
  measure "select (coalesce((select dag_hash from serialized_dag where dag_id = 'incremental_probe'), '') <> '$previous')::text" true "edit-$revision"
  previous="$(probe_hash)"
done

write_probe "token_aaaaaa"
measure "select (coalesce((select dag_hash from serialized_dag where dag_id = 'incremental_probe'), '') <> '$previous')::text" true "edit-baseline"
sleep 0.5
marker="$(psql_q "select now()")"
.venv/bin/python - "$PWD/$PROBE" <<'PY'
import os
import pathlib
import sys

path = pathlib.Path(sys.argv[1])
before = path.stat()
old = path.read_text()
assert "token_aaaaaa" in old
new = old.replace("token_aaaaaa", "token_bbbbbb")
assert len(new) == len(old)
tmp = path.with_name(".incremental_probe.tmp")
tmp.write_text(new)
os.utime(tmp, ns=(before.st_atime_ns, before.st_mtime_ns))
os.replace(tmp, path)
PY
# The child runs in a Docker bind-mount container; the host-side scan must still notice the
# atomic replacement with identical size and mtime (inode/ctime or the hash fallback).
if ! measure "select (last_parsed_time > '$marker')::text from dag where dag_id = 'incremental_probe'" true "atomic-same-mtime-size"; then
  psql_q "select dag_id || '|' || last_parsed_time || '|' || is_stale from dag where dag_id = 'incremental_probe'"
  psql_q "select filename || '|' || coalesce(left(stacktrace, 300), '-') from import_error" || true
  tail -30 /tmp/dagproc-incremental.log >&2
  exit 1
fi

write_added
measure "select count(*) from serialized_dag where dag_id = 'incremental_added'" 1 "add"
psql_q "select count(*) from dag where dag_id = 'incremental_added'" | grep -qx 1 || {
  echo "added DAG row is missing" >&2
  exit 1
}
rm -f "$ADDED"
measure "select coalesce((select is_stale from dag where dag_id = 'incremental_added'), false)::text" true "delete"

# Priority reparse through the native API front door (`PUT /parseDagFile` notifies the loop).
PORT=18080 sh scripts/run-rust-server.sh > "$WORK/server.log" 2>&1 &
for _ in $(seq 1 90); do
  code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
  [ "$code" = "200" ] && break
  sleep 1
done
[ "$code" = "200" ] || { echo "the native API front door did not start" >&2; tail -30 "$WORK/server.log" >&2; exit 1; }
# The front door's original child runs `compose up -d`; keep the reference dag-processor out of the
# priority measurement.
$COMPOSE stop airflow-dag-processor >/dev/null
TOKEN="$(cat .dev-token)"
FILE_TOKEN=$(curl -sS -H "Authorization: Bearer $TOKEN" \
  "http://localhost:18080/api/v2/dags?limit=200" \
  | .venv/bin/python -c 'import json,sys; print(next(d["file_token"] for d in json.load(sys.stdin)["dags"] if d["dag_id"] == "incremental_probe"))')
[ -n "$FILE_TOKEN" ] || { echo "no file_token for incremental_probe" >&2; exit 1; }
for repeat in 1 2 3; do
  marker="$(psql_q "select now()")"
  status=$(curl -sS -o "$WORK/parse-$repeat.json" -w '%{http_code}' -X PUT \
    -H "Authorization: Bearer $TOKEN" "http://localhost:18080/api/v2/parseDagFile/$FILE_TOKEN")
  [ "$status" = "201" ] || {
    echo "PUT /parseDagFile returned $status: $(cat "$WORK/parse-$repeat.json")" >&2
    exit 1
  }
  measure "select (last_parsed_time > '$marker')::text from dag where dag_id = 'incremental_probe'" true "priority-$repeat" 10
done

# Missed NOTIFY fallback: a direct row insert (no pg_notify) is picked up by the 1 s poll.
marker="$(psql_q "select now()")"
psql_q "insert into dag_priority_parsing_request (id, bundle_name, relative_fileloc)
        values (md5('dags-folder|incremental_probe.py'), 'dags-folder', 'incremental_probe.py')" >/dev/null
measure "select (last_parsed_time > '$marker')::text from dag where dag_id = 'incremental_probe'" true "priority-poll-fallback" 10

# Per-bundle scan failure isolation: a symlink loop in one bundle must not stop other bundles
# from picking up edits, must not stale its own Dags, must not flood the log, and must recover.
BAD_BUNDLE="$WORK/roots/trees/example_dags"
[ -d "$BAD_BUNDLE" ] || { echo "missing mirrored example_dags root" >&2; exit 1; }
stale_before="$(psql_q "select count(*) from dag where bundle_name = 'example_dags' and is_stale")"
live_before="$(psql_q "select count(*) from dag where bundle_name = 'example_dags' and not is_stale")"
ln -s . "$BAD_BUNDLE/__loop__"
for _ in $(seq 1 60); do
  grep -q "bundle example_dags scan failed" /tmp/dagproc-incremental.log 2>/dev/null && break
  sleep 0.2
done
grep -q "bundle example_dags scan failed" /tmp/dagproc-incremental.log || {
  echo "failed bundle was not reported" >&2
  tail -30 /tmp/dagproc-incremental.log >&2
  exit 1
}
failed_logs_before="$(grep -c "bundle example_dags scan failed" /tmp/dagproc-incremental.log || true)"
# Priority requests and the periodic stale cleanup still work for the failed bundle without
# staling its Dags or crashing the loop.
failed_rel="$(psql_q "select relative_fileloc from dag where bundle_name = 'example_dags' and not is_stale and relative_fileloc is not null order by relative_fileloc limit 1")"
[ -n "$failed_rel" ] || { echo "no failed-bundle file for priority request" >&2; exit 1; }
marker="$(psql_q "select now()")"
psql_q "insert into dag_priority_parsing_request (id, bundle_name, relative_fileloc)
        values (md5('example_dags|$failed_rel'), 'example_dags', '$failed_rel')" >/dev/null
measure "select (last_parsed_time > '$marker')::text from dag where bundle_name = 'example_dags' and relative_fileloc = '$failed_rel' limit 1" true "priority-in-failed-bundle" 15
sleep 2
[ "$(psql_q "select count(*) from dag where bundle_name = 'example_dags' and is_stale")" = "$stale_before" ] || {
  echo "failed bundle staled a Dag" >&2
  exit 1
}
[ "$(psql_q "select count(*) from dag where bundle_name = 'example_dags' and not is_stale")" = "$live_before" ] || {
  echo "failed bundle lost Dags" >&2
  exit 1
}
[ "$(grep -c "bundle example_dags scan failed" /tmp/dagproc-incremental.log || true)" = "$failed_logs_before" ] || {
  echo "failed bundle flooded the log" >&2
  exit 1
}
previous="$(probe_hash)"
write_probe "after bundle failure"
measure "select (coalesce((select dag_hash from serialized_dag where dag_id = 'incremental_probe'), '') <> '$previous')::text" true "edit-while-other-bundle-failed"
rm -f "$BAD_BUNDLE/__loop__"
for _ in $(seq 1 60); do
  grep -q "bundle example_dags scan recovered" /tmp/dagproc-incremental.log 2>/dev/null && break
  sleep 0.2
done
grep -q "bundle example_dags scan recovered" /tmp/dagproc-incremental.log || {
  echo "failed bundle did not recover" >&2
  tail -30 /tmp/dagproc-incremental.log >&2
  exit 1
}
[ "$(psql_q "select count(*) from dag where bundle_name = 'example_dags' and is_stale")" = "$stale_before" ] || {
  echo "recovered bundle staled a Dag" >&2
  exit 1
}
echo "bundle-failure: edit served while example_dags failed, no stale, log throttled, recovered"

# Default discovery stays in Rust: no `discover` child request.
if grep -qx discover "$WORK/modes.log" 2>/dev/null; then
  echo "default config spawned Python discovery" >&2
  exit 1
fi
grep -qx parse "$WORK/modes.log" || {
  echo "child request log is missing parse modes" >&2
  exit 1
}

# A non-default `[core] might_contain_dag_callable` takes the candidate decision from the Python
# child (`--discover`), while Rust still handles stat/hash change detection and parsing.
kill "$NATIVE_PID" 2>/dev/null || true
wait "$NATIVE_PID" 2>/dev/null || true
NATIVE_PID=""
: > "$WORK/modes.log"
rm -f /tmp/dagproc-incremental-custom.log
AIRFLOW__CORE__MIGHT_CONTAIN_DAG_CALLABLE=custom_might_contain.reject_canary \
RUST_DAGPROC_BUNDLE_ROOT_MAP="$ROOTS_MAP" \
RUST_DAGPROC_CHILD="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml run --rm -T -i --no-deps -e AIRFLOW__CORE__MIGHT_CONTAIN_DAG_CALLABLE=custom_might_contain.reject_canary -v $PWD/scripts:/scripts:ro -v $PWD/harness/dagproc/fixtures:/probe:ro -v $WORK:/work:rw --entrypoint python airflow-dag-processor /probe/mode_probe_child.py" \
RUST_DAGPROC_WORKDIR="$WORK" \
RUST_DAGPROC_CHILD_WORK=/work \
RUST_DAGPROC_INCREMENTAL=1 \
AIRFLOW__CORE__MIN_SERIALIZED_DAG_UPDATE_INTERVAL=0 \
AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL=2 \
AIRFLOW__DAG_PROCESSOR__MIN_FILE_PROCESS_INTERVAL=3600 \
  target/debug/airflow-dagproc > /tmp/dagproc-incremental-custom.log 2>&1 &
NATIVE_PID=$!
for _ in $(seq 1 600); do
  if grep -q "file(s) parsed in" /tmp/dagproc-incremental-custom.log 2>/dev/null; then break; fi
  kill -0 "$NATIVE_PID" 2>/dev/null || { tail -30 /tmp/dagproc-incremental-custom.log >&2; exit 1; }
  grep -q "bundle .* scan failed" /tmp/dagproc-incremental-custom.log 2>/dev/null && {
    tail -30 /tmp/dagproc-incremental-custom.log >&2
    exit 1
  }
  sleep 0.5
done
grep -q "file(s) parsed in" /tmp/dagproc-incremental-custom.log || {
  echo "custom-callable discovery did not finish the first pass" >&2
  tail -30 /tmp/dagproc-incremental-custom.log >&2
  exit 1
}
grep -qx discover "$WORK/modes.log" || {
  echo "custom might_contain_dag_callable did not use the Python discover child" >&2
  exit 1
}
[ "$(psql_q "select is_stale::text from dag where dag_id = 'canary'")" = "true" ] || {
  echo "custom callable candidate decision did not exclude canary" >&2
  exit 1
}
previous="$(probe_hash)"
write_probe "after custom callable discovery"
measure "select (coalesce((select dag_hash from serialized_dag where dag_id = 'incremental_probe'), '') <> '$previous')::text" true "edit-with-custom-callable" 10
echo "custom-callable: rejected canary via Python discover, Rust stat/hash edit pickup intact"
echo "incremental: edit/add/delete/priority picked up without full rescan"
