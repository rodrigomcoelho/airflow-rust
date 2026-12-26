#!/usr/bin/env bash
# DP-09/DP-10/DP-03 configuration A/B: with [core] Dag defaults changed in airflow.cfg, a Dag with
# owner_links, a Dag at its non-backfill run limit and two bundles, the 3.4.1 dag-processor and the
# native one write the same `dag`, `dag_owner_attributes` and `dag_bundle` rows; a processor
# started with --bundle-name leaves the other bundle's Dags, import errors and stale marks alone;
# and an unknown --bundle-name is refused like the reference CLI.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(pwd)/harness/dagproc"
CFG="config/airflow.cfg"
SAVED="$WORK/config-options-airflow.cfg"
EXTRA="config/config_options_dags"
WANT="'config_options_owner_links','config_options_run_limit','config_options_once_limit','config_options_extra','config_options_stale'"
TMP="$(mktemp -d "$WORK/.config-options.XXXXXX")"
ROOTS=""
NATIVE_PID=""
SCOPED="dagproc-config-options-$$"
NATIVE_PREFIX=()

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }

wait_for() {
  local sql="$1" expected="$2" timeout="${3:-300}" got=""
  for _ in $(seq 1 "$timeout"); do
    got="$(psql_q "$sql")"
    [ "$got" = "$expected" ] && return 0
    sleep 1
  done
  echo "TIMEOUT waiting for $expected, got: ${got:-<empty>} ($sql)" >&2
  return 1
}

cleanup() {
  rc=$?
  if [ -n "$NATIVE_PID" ]; then kill "$NATIVE_PID" 2>/dev/null || true; fi
  kill_own target/debug/airflow-dagproc
  if [ -f "$SAVED" ]; then cp "$SAVED" "$CFG"; fi
  if [ -n "$ROOTS" ]; then rm -rf "$ROOTS"; fi
  rm -rf "$EXTRA"
  rm -f "$SAVED" dags/config_options.py dags/config_options_broken.py dags/config_options_stale.py
  docker rm -f "$SCOPED" >/dev/null 2>&1 || true
  if [ "$rc" -eq 0 ]; then
    rm -rf "$TMP"
  else
    # The CI log has only what the step printed: keep every file the phases wrote.
    dest="/tmp/dagproc-config-options.$$"
    rm -rf "$dest"
    cp -R "$TMP" "$dest" 2>/dev/null || true
    echo "logs copied to $dest (exit $rc)" >&2
  fi
  $COMPOSE start airflow-dag-processor >/dev/null 2>&1 || true
}
trap cleanup EXIT

phase() { echo "phase[$(date -u +%Y-%m-%dT%H:%M:%SZ)]: $*" >&2; }

# Stops a native process: SIGTERM, at most 15 s, then SIGKILL with an error that names it.
stop_native() {
  local pid="$1" name="$2"
  [ -n "$pid" ] || return 0
  kill "$pid" 2>/dev/null || true
  for _ in $(seq 1 15); do
    kill -0 "$pid" 2>/dev/null || { wait "$pid" 2>/dev/null || true; return 0; }
    sleep 1
  done
  echo "$name did not end on SIGTERM after 15 s; killing it" >&2
  kill -9 "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  echo "phase: $name was force-killed" >&2
}

# The end rule of a scoped processor on either side: the bundle's Dag was parsed and its bad
# file recorded, instead of 3.4.1's `--num-runs`, which waits for every file entry to be
# processed and never ends when one is not (manager.py:1798).
wait_bundle_parsed() {
  local bundle="$1" dags="$2" errors="$3" timeout="${4:-300}"
  wait_for "select count(*) from dag where bundle_name = '$bundle' and last_parsed_time is not null and not is_stale" "$dags" "$timeout" &&
    wait_for "select count(*) from import_error where bundle_name = '$bundle'" "$errors" "$timeout"
}

# ---- the configuration and the fixture Dags ------------------------------------------------
[ -f "$SAVED" ] || cp "$CFG" "$SAVED"
.venv/bin/python - "$CFG" <<'PY'
import re
import sys

path = sys.argv[1]
text = open(path).read()


def set_core(key, value):
    global text
    text, count = re.subn(rf"(?m)^{key} = .*$", f"{key} = {value}", text, count=1)
    assert count == 1, key


set_core("max_active_tasks_per_dag", "3")
set_core("max_active_runs_per_dag", "1")
set_core("max_consecutive_failed_dag_runs_per_dag", "2")
old = """dag_bundle_config_list = [
        {
            "name": "dags-folder",
            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
            "kwargs": {}
        }
    ]"""
new = """dag_bundle_config_list = [
        {
            "name": "dags-folder",
            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
            "kwargs": {}
        },
        {
            "name": "config-options",
            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
            "kwargs": {"path": "/opt/airflow/config/config_options_dags"}
        }
    ]"""
assert old in text, "dag_bundle_config_list default block not found"
text = text.replace(old, new)
open(path, "w").write(text)
PY

cat > dags/config_options.py <<'PY'
from datetime import datetime

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

with DAG(
    dag_id="config_options_owner_links",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    owner_links={"alice": "https://alice.example", "bob": "https://bob.example"},
):
    EmptyOperator(task_id="probe")

# No max_active_runs: the [core] default (1) applies.
with DAG(
    dag_id="config_options_run_limit",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
):
    EmptyOperator(task_id="probe")

# @once is can_be_scheduled in 3.4.1: an active run reaches the [core] max_active_runs (1).
with DAG(
    dag_id="config_options_once_limit",
    schedule="@once",
    start_date=datetime(2026, 1, 1),
    catchup=False,
):
    EmptyOperator(task_id="probe")
PY
cat > dags/config_options_broken.py <<'PY'
from airflow.sdk import DAG

raise RuntimeError("config-options fixture: this file cannot be imported")
PY
write_stale() {
  cat > dags/config_options_stale.py <<'PY'
from airflow.sdk import DAG

with DAG(dag_id="config_options_stale", schedule=None):
    pass
PY
}
write_stale
mkdir -p "$EXTRA"
cat > "$EXTRA/extra.py" <<'PY'
from airflow.sdk import DAG

with DAG(dag_id="config_options_extra", schedule=None):
    pass
PY
cat > "$EXTRA/broken.py" <<'PY'
from airflow.sdk import DAG

raise RuntimeError("config-options fixture: this file cannot be imported")
PY

# ---- dumps ----------------------------------------------------------------------------------
dump_rows() {
  psql_q "select coalesce(json_agg(t order by dag_id), '[]')::text from (select * from dag where dag_id in ($WANT)) t" > "$1-dag.json"
  psql_q "select coalesce(json_agg(json_build_object('dag_id', dag_id, 'owner', owner, 'link', link) order by dag_id, owner), '[]')::text from dag_owner_attributes where dag_id in ($WANT)" > "$1-owner.json"
  psql_q "select coalesce(json_agg(json_build_object('name', name, 'active', active) order by name), '[]')::text from dag_bundle" > "$1-bundle.json"
}

dump_scope() {
  psql_q "select json_build_object(
    'bundles', (select json_agg(json_build_object('name', name, 'active', active) order by name) from dag_bundle),
    'extra_dags', (select json_agg(json_build_object('dag_id', dag_id, 'is_stale', is_stale) order by dag_id) from dag where bundle_name = 'config-options'),
    'extra_errors', (select count(*) from import_error where bundle_name = 'config-options'),
    'main_stale', (select is_stale from dag where dag_id = 'config_options_stale'),
    'main_errors', (select count(*) from import_error where bundle_name = 'dags-folder')
  )::text" > "$1"
}

# ---- reference run --------------------------------------------------------------------------
phase "reference parse"
sh scripts/db-reset.sh >/dev/null
wait_for "select count(*) from dag where dag_id in ($WANT) and last_parsed_time is not null and not is_stale" 5 "${DAGPROC_REFERENCE_WAIT:-600}"
wait_for "select count(*) from import_error where filename in ('config_options_broken.py', 'broken.py')" 2 300

# One active run reaches the [core] max_active_runs (1): re-parse and the flag is set.
psql_q "insert into dag_run (dag_id, run_id, state, run_type, logical_date, run_after) \
        values ('config_options_run_limit', 'limit-run', 'running', 'scheduled', now(), now())" >/dev/null
psql_q "insert into dag_run (dag_id, run_id, state, run_type, logical_date, run_after) \
        values ('config_options_once_limit', 'once-run', 'running', 'scheduled', now(), now())" >/dev/null
touch dags/config_options.py
wait_for "select exceeds_max_non_backfill from dag where dag_id = 'config_options_run_limit'" t 300
wait_for "select exceeds_max_non_backfill from dag where dag_id = 'config_options_once_limit'" t 300

# The stale mark of a Dag the scoped processor does not parse must survive it.
rm dags/config_options_stale.py
wait_for "select is_stale from dag where dag_id = 'config_options_stale'" t 300
# A reset makes new Dag rows: put the pause flag every side would own back to one value.
psql_q "update dag set is_paused = false" >/dev/null
dump_rows "$TMP/reference"

phase "reference scoped run"
$COMPOSE stop airflow-dag-processor >/dev/null
# Clear the markers so the wait below proves this scoped processor parsed the bundle.
psql_q "update dag set last_parsed_time = null where bundle_name = 'config-options'" >/dev/null
psql_q "delete from import_error where bundle_name = 'config-options'" >/dev/null
$COMPOSE run --rm -d --no-deps --name "$SCOPED" airflow-dag-processor \
  dag-processor --bundle-name config-options >/dev/null
wait_bundle_parsed config-options 1 1 300
docker logs "$SCOPED" > "$TMP/reference-scope.log" 2>&1 || true
docker rm -f "$SCOPED" >/dev/null
dump_scope "$TMP/reference-scope.json"
$COMPOSE start airflow-dag-processor >/dev/null

# ---- native run -----------------------------------------------------------------------------
phase "native parse"
sh scripts/db-reset.sh >/dev/null
$COMPOSE stop airflow-dag-processor >/dev/null
write_stale
psql_q "insert into dag_run (dag_id, run_id, state, run_type, logical_date, run_after) \
        values ('config_options_run_limit', 'limit-run', 'running', 'scheduled', now(), now())" >/dev/null
psql_q "insert into dag_run (dag_id, run_id, state, run_type, logical_date, run_after) \
        values ('config_options_once_limit', 'once-run', 'running', 'scheduled', now(), now())" >/dev/null
ROOTS="$(mktemp -d "$WORK/.roots.XXXXXX")"
ROOTS_MAP="$(sh harness/lib/dagproc-roots.sh "$ROOTS")"
CHILD="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml run --rm -T -i --no-deps -v $PWD/scripts:/scripts:ro -v $TMP:/work:rw --entrypoint python airflow-dag-processor /scripts/dagproc_child.py"
native() {
  RUST_DAGPROC_BUNDLE_ROOT_MAP="$ROOTS_MAP" \
  RUST_DAGPROC_CHILD="$CHILD" \
  RUST_DAGPROC_WORKDIR="$TMP" \
  RUST_DAGPROC_CHILD_WORK=/work \
  AIRFLOW_CONFIG="$PWD/$CFG" \
    ${NATIVE_PREFIX[@]+"${NATIVE_PREFIX[@]}"} target/debug/airflow-dagproc "$@"
}

native > "$TMP/native.log" 2>&1 &
NATIVE_PID=$!
wait_for "select count(*) from dag where dag_id in ($WANT) and last_parsed_time is not null and not is_stale" 5 600
wait_for "select exceeds_max_non_backfill from dag where dag_id = 'config_options_run_limit'" t 300
wait_for "select exceeds_max_non_backfill from dag where dag_id = 'config_options_once_limit'" t 300
rm dags/config_options_stale.py
wait_for "select is_stale from dag where dag_id = 'config_options_stale'" t 300
psql_q "update dag set is_paused = false" >/dev/null
dump_rows "$TMP/native"
stop_native "$NATIVE_PID" "native full run"
NATIVE_PID=""

phase "native scoped run"
psql_q "update dag set last_parsed_time = null where bundle_name = 'config-options'" >/dev/null
psql_q "delete from import_error where bundle_name = 'config-options'" >/dev/null
native --bundle-name config-options > "$TMP/native-scope.log" 2>&1 &
NATIVE_PID=$!
wait_bundle_parsed config-options 1 1 300
dump_scope "$TMP/native-scope.json"
stop_native "$NATIVE_PID" "native scoped run"
NATIVE_PID=""

# ---- unknown bundle name: both refuse before parsing -----------------------------------------
phase "unknown bundle and invalid integer"
if timeout 120 $COMPOSE run --rm -T --no-deps airflow-dag-processor dag-processor --bundle-name does-not-exist \
  > "$TMP/reference-unknown.log" 2>&1; then
  echo "the reference dag-processor accepted an unknown bundle name" >&2
  tail -20 "$TMP/reference-unknown.log" >&2
  exit 1
fi
grep -q "Bundles not found: does-not-exist" "$TMP/reference-unknown.log" || {
  echo "reference unknown-bundle message mismatch" >&2
  tail -20 "$TMP/reference-unknown.log" >&2
  exit 1
}
NATIVE_PREFIX=(timeout 120)
if native --bundle-name does-not-exist > "$TMP/native-unknown.log" 2>&1; then
  echo "the native dag-processor accepted an unknown bundle name" >&2
  tail -20 "$TMP/native-unknown.log" >&2
  exit 1
fi
grep -q "Bundles not found: does-not-exist" "$TMP/native-unknown.log" || {
  echo "native unknown-bundle message mismatch" >&2
  tail -20 "$TMP/native-unknown.log" >&2
  exit 1
}
NATIVE_PREFIX=()

# A wrong integer default stops the service with the option name (3.4.1 raises from conf.getint).
NATIVE_PREFIX=(timeout 120)
if AIRFLOW__CORE__MAX_ACTIVE_RUNS_PER_DAG=abc native --num-runs 1 > "$TMP/native-invalid.log" 2>&1; then
  echo "the native dag-processor accepted max_active_runs_per_dag = abc" >&2
  tail -20 "$TMP/native-invalid.log" >&2
  exit 1
fi
NATIVE_PREFIX=()
grep -q "max_active_runs_per_dag" "$TMP/native-invalid.log" || {
  echo "native invalid-integer message missing max_active_runs_per_dag" >&2
  tail -20 "$TMP/native-invalid.log" >&2
  exit 1
}

# Invalid [dag_processor] health_check_threshold stops the start (conf.getint).
if timeout 120 $COMPOSE run --rm -T --no-deps \
  -e AIRFLOW__DAG_PROCESSOR__HEALTH_CHECK_THRESHOLD=abc \
  airflow-dag-processor dag-processor --num-runs 1 > "$TMP/reference-bad-threshold.log" 2>&1; then
  echo "the reference dag-processor accepted health_check_threshold = abc" >&2
  tail -20 "$TMP/reference-bad-threshold.log" >&2
  exit 1
fi
NATIVE_PREFIX=(timeout 120)
if AIRFLOW__DAG_PROCESSOR__HEALTH_CHECK_THRESHOLD=abc native --num-runs 1 > "$TMP/native-bad-threshold.log" 2>&1; then
  echo "the native dag-processor accepted health_check_threshold = abc" >&2
  tail -20 "$TMP/native-bad-threshold.log" >&2
  exit 1
fi
NATIVE_PREFIX=()
grep -q "health_check_threshold" "$TMP/native-bad-threshold.log" || {
  echo "native invalid-threshold message missing health_check_threshold" >&2
  tail -20 "$TMP/native-bad-threshold.log" >&2
  exit 1
}

# An unparsable dag_bundle_config_list must fail at start with --bundle-name (3.4.1).
if timeout 120 $COMPOSE run --rm -T --no-deps \
  -e AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST=not-json \
  airflow-dag-processor dag-processor --bundle-name does-not-exist > "$TMP/reference-bad-bundles.log" 2>&1; then
  echo "the reference dag-processor accepted --bundle-name with an unparsable dag_bundle_config_list" >&2
  tail -20 "$TMP/reference-bad-bundles.log" >&2
  exit 1
fi
NATIVE_PREFIX=(timeout 120)
if AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST=not-json native --bundle-name does-not-exist > "$TMP/native-bad-bundles.log" 2>&1; then
  echo "the native dag-processor accepted --bundle-name with an unparsable dag_bundle_config_list" >&2
  tail -20 "$TMP/native-bad-bundles.log" >&2
  exit 1
fi
NATIVE_PREFIX=()
grep -q "dag_bundle_config_list" "$TMP/native-bad-bundles.log" || {
  echo "native unparsable-bundle-list message missing dag_bundle_config_list" >&2
  tail -20 "$TMP/native-bad-bundles.log" >&2
  exit 1
}

# ---- compare --------------------------------------------------------------------------------
.venv/bin/python - "$TMP" <<'PY'
import json
import sys

tmp = sys.argv[1]
# Columns another process owns or that depend on the wall clock and the bundle version.
MASK = {
    "last_parsed_time", "last_parse_duration", "bundle_version", "deadline",
    "next_dagrun", "next_dagrun_data_interval_start", "next_dagrun_data_interval_end",
    "next_dagrun_create_after", "next_dagrun_partition_key", "next_dagrun_partition_date",
}
failures = []


def load(name):
    return json.load(open(f"{tmp}/{name}"))


def masked(rows):
    return [{key: (None if key in MASK else value) for key, value in row.items()} for row in rows]


for part in ("dag", "owner"):
    reference = load(f"reference-{part}.json")
    native = load(f"native-{part}.json")
    if part == "dag":
        reference, native = masked(reference), masked(native)
    if reference != native:
        failures.append(f"{part}: {reference} != {native}")
for part in ("bundle",):
    reference = load(f"reference-{part}.json")
    native = load(f"native-{part}.json")
    if reference != native:
        failures.append(f"{part}: {reference} != {native}")

reference = json.load(open(f"{tmp}/reference-scope.json"))
native = json.load(open(f"{tmp}/native-scope.json"))
if reference != native:
    failures.append(f"scope: {reference} != {native}")
for name in ("config-options", "dags-folder"):
    if {"name": name, "active": True} not in native["bundles"]:
        failures.append(f"scope bundle {name} is not active: {native['bundles']}")
if native["extra_errors"] != 1 or native["main_errors"] < 1:
    failures.append(f"scope import errors: {native}")
if native["main_stale"] is not True:
    failures.append(f"scope stale mark: {native}")

for failure in failures:
    print(f"FAIL {failure}")
print("config options: dag, dag_owner_attributes, dag_bundle and bundle scope match 3.4.1")
sys.exit(1 if failures else 0)
PY
