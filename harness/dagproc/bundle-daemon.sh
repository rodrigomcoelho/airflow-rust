#!/usr/bin/env bash
# DP-02 gate: a Git Dag bundle parsed by the native dag-processor gives the same `dag` rows as
# the 3.4.1 dag-processor, and a broken remote does not stop a healthy local bundle.
#
# The bundle classes run in the Python child on both sides; this compares what the managers
# persist for the same local bare repository (no network).
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(pwd)/harness/dagproc"
GIT="$WORK/.git-bundle-e2e"
CID=""
RUST_PID=""
cleanup() {
  if [ -n "$RUST_PID" ]; then kill "$RUST_PID" 2>/dev/null || true; fi
  if [ -n "$CID" ]; then docker stop "$CID" >/dev/null 2>&1 || true; fi
  rm -rf "$GIT"
  rm -f "$WORK"/bundle-daemon-*.json
  $COMPOSE start airflow-dag-processor >/dev/null 2>&1 || true
}
trap cleanup EXIT

psql_q() {
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null
}

rm -rf "$GIT"
mkdir -p "$GIT/src"
git init -q -b main "$GIT/src"
git -C "$GIT/src" config user.email harness@example.com
git -C "$GIT/src" config user.name harness
for name in dag_a dag_b; do
  printf 'from airflow import DAG\n\ndag = DAG(dag_id="%s", schedule=None)\n' "$name" > "$GIT/src/$name.py"
done
git -C "$GIT/src" add .
git -C "$GIT/src" commit -qm first
git clone -q --bare "$GIT/src" "$GIT/bare.git"
mkdir -p "$GIT/storage"

BUNDLE_CONFIG='[{"name":"e2e-git","classpath":"airflow.providers.git.bundles.git.GitDagBundle","kwargs":{"tracking_ref":"main","repo_url":"file:///work/.git-bundle-e2e/bare.git"}}]'
ENV=(
  -e "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST=$BUNDLE_CONFIG"
  -e AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_STORAGE_PATH=/work/.git-bundle-e2e/storage
  -e GIT_CONFIG_COUNT=1 -e GIT_CONFIG_KEY_0=safe.directory -e GIT_CONFIG_VALUE_0=*
)

dump() { # bundle output
  psql_q "select json_agg(json_build_object('dag_id', dag_id, 'bundle_name', bundle_name, 'fileloc', fileloc, 'relative_fileloc', relative_fileloc, 'is_stale', is_stale) order by dag_id)::text from dag where bundle_name = '$1'" > "$2"
}

wait_rows() { # bundle expected live count
  local bundle="$1" expected="$2" rows=""
  for _ in $(seq 1 180); do
    rows=$(psql_q "select count(*) from dag where bundle_name = '$bundle' and not is_stale")
    if [ "${rows:-0}" = "$expected" ]; then return 0; fi
    sleep 1
  done
  echo "expected $expected live $bundle Dag(s), have ${rows:-0}" >&2
  return 1
}

compare() { # label
  .venv/bin/python - "$WORK" "$1" <<'PY'
import json
import sys

work, label = sys.argv[1], sys.argv[2]
original = json.load(open(f"{work}/bundle-daemon-original-{label}.json"))
rust = json.load(open(f"{work}/bundle-daemon-rust-{label}.json"))
if original != rust:
    print(f"BUNDLE DAEMON MISMATCH ({label})", file=sys.stderr)
    print(f"  3.4.1: {json.dumps(original, sort_keys=True)}", file=sys.stderr)
    print(f"  rust : {json.dumps(rust, sort_keys=True)}", file=sys.stderr)
    sys.exit(1)
print(f"bundle daemon ({label}): {len(rust or [])} dag row(s) identical to 3.4.1")
PY
}

# One round: reset, run 3.4.1 to completion, dump; reset, run the native processor, dump; compare.
round() {
  local label="$1" expected="$2"
  $COMPOSE stop airflow-dag-processor >/dev/null
  sh scripts/db-reset.sh >/dev/null
  $COMPOSE stop airflow-dag-processor >/dev/null
  CID=$($COMPOSE run -d --rm --no-deps "${ENV[@]}" -v "$WORK:/work:rw" airflow-dag-processor dag-processor | tail -1)
  wait_rows e2e-git "$expected"
  docker stop "$CID" >/dev/null
  CID=""
  dump e2e-git "$WORK/bundle-daemon-original-$label.json"

  sh scripts/db-reset.sh >/dev/null
  $COMPOSE stop airflow-dag-processor >/dev/null
  RUST_DAGPROC_BUNDLE_ROOT_MAP="{\"/work\": \"$WORK\"}" \
  RUST_DAGPROC_CHILD="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml run --rm -T -i --no-deps ${ENV[*]} -v $PWD/scripts:/scripts:ro -v $WORK:/work:rw --entrypoint python airflow-dag-processor /scripts/dagproc_child.py" \
  RUST_DAGPROC_WORKDIR="$WORK" \
  RUST_DAGPROC_CHILD_WORK=/work \
    target/debug/airflow-dagproc > "/tmp/bundle-daemon-rust-$label.log" 2>&1 &
  RUST_PID=$!
  wait_rows e2e-git "$expected"
  kill "$RUST_PID" 2>/dev/null || true
  wait "$RUST_PID" 2>/dev/null || true
  RUST_PID=""
  dump e2e-git "$WORK/bundle-daemon-rust-$label.json"

  compare "$label"
}

round first 2

# A commit that changes one Dag and removes the other: the removed one turns stale.
printf 'from airflow import DAG\n\ndag = DAG(dag_id="dag_a", schedule=None)  # changed\n' > "$GIT/src/dag_a.py"
git -C "$GIT/src" rm -q dag_b.py
git -C "$GIT/src" add .
git -C "$GIT/src" commit -qm second
git -C "$GIT/src" push -q "$GIT/bare.git" main
round second 1

# A broken remote next to the healthy local folder: the local Dags are parsed exactly as 3.4.1
# does while the broken bundle keeps failing and retrying.
BROKEN_CONFIG='[{"name":"broken-git","classpath":"airflow.providers.git.bundles.git.GitDagBundle","kwargs":{"tracking_ref":"main","repo_url":"file:///work/.git-bundle-e2e/missing.git"}},{"name":"dags-folder","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{}}]'
BROKEN_ENV=(
  -e "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST=$BROKEN_CONFIG"
  -e GIT_CONFIG_COUNT=1 -e GIT_CONFIG_KEY_0=safe.directory -e GIT_CONFIG_VALUE_0=*
)
$COMPOSE stop airflow-dag-processor >/dev/null
sh scripts/db-reset.sh >/dev/null
$COMPOSE stop airflow-dag-processor >/dev/null
CID=$($COMPOSE run -d --rm --no-deps "${BROKEN_ENV[@]}" -v "$WORK:/work:rw" airflow-dag-processor dag-processor | tail -1)
expected=0
previous=-1
stable=0
for _ in $(seq 1 180); do
  rows=$(psql_q "select count(*) from dag where bundle_name = 'dags-folder' and not is_stale")
  if [ "${rows:-0}" -gt 0 ] && [ "${rows:-0}" = "$previous" ]; then stable=$((stable + 1)); else stable=0; fi
  previous=${rows:-0}
  if [ "$stable" -ge 5 ]; then expected=$rows; break; fi
  sleep 1
done
[ "$expected" -gt 0 ] || { echo "3.4.1 parsed no local Dag next to the broken remote" >&2; exit 1; }
docker stop "$CID" >/dev/null
CID=""
dump dags-folder "$WORK/bundle-daemon-original-broken.json"

sh scripts/db-reset.sh >/dev/null
$COMPOSE stop airflow-dag-processor >/dev/null
RUST_DAGPROC_BUNDLE_ROOT_MAP="{\"/work\": \"$WORK\", \"/opt/airflow/dags\": \"$PWD/dags\"}" \
RUST_DAGPROC_CHILD="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml run --rm -T -i --no-deps ${BROKEN_ENV[*]} -v $PWD/scripts:/scripts:ro -v $WORK:/work:rw --entrypoint python airflow-dag-processor /scripts/dagproc_child.py" \
RUST_DAGPROC_WORKDIR="$WORK" \
RUST_DAGPROC_CHILD_WORK=/work \
  target/debug/airflow-dagproc > /tmp/bundle-daemon-rust-broken.log 2>&1 &
RUST_PID=$!
wait_rows dags-folder "$expected"
kill "$RUST_PID" 2>/dev/null || true
wait "$RUST_PID" 2>/dev/null || true
RUST_PID=""
dump dags-folder "$WORK/bundle-daemon-rust-broken.json"
compare broken

broken_dags=$(psql_q "select count(*) from dag where bundle_name = 'broken-git'")
[ "$broken_dags" = "0" ] || { echo "the broken bundle produced Dag rows" >&2; exit 1; }
echo "broken remote: $expected local Dag(s) parsed as in 3.4.1, no broken-git Dag"
