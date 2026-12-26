#!/usr/bin/env bash
# A/B gate for asset watchers (TR-01): the reference 3.4.1 Dag processor and triggerer, then
# `airflow-dagproc` and `airflow-triggerer`, run against the same seeded metadata database with
# an isolated Dag bundle:
#
#   1. parse: every watcher trigger row and asset_watcher row is written (one shared trigger in
#      one file, the same trigger in two files, one trigger that will yield events);
#   2. events: the triggerer runs the watchers, the event trigger yields twice: two
#      asset_event rows and the consumer Dag queued for each;
#   3. pause: the Dags are paused and reparsed: watchers are removed and the triggerer cleans
#      the unreferenced trigger rows.
#
# Then an upgrade pass parses the bundle with one processor and reparses it with the other one
# (both orders): no trigger or watcher row may change, ids included. The fixture kwargs carry a
# timedelta, a value that is not a plain string.
#
# After each phase the watcher tables are dumped and compared row by row: trigger kwargs are
# Fernet-decrypted (the token differs on every call), ids are resolved to what they mean.
#
#   sh harness/dagproc/watchers.sh            # both sides and the comparison
#   sh harness/dagproc/watchers.sh original   # one side (the original output is kept for reuse)
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh

MODE="${1:-both}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(pwd)/harness/dagproc"
FIXTURES="$WORK/fixtures/watchers"
STAGE="$(mktemp -d "$WORK/.watchers.XXXXXX")"
BUNDLE="$STAGE/bundle"
OUT="$STAGE/out"
BUNDLE_PATH=/opt/airflow/harness-watchers
BUNDLE_CONFIG="[{\"name\":\"harness-watchers\",\"classpath\":\"airflow.dag_processing.bundles.local.LocalDagBundle\",\"kwargs\":{\"path\":\"$BUNDLE_PATH\"}}]"
TRIGGERER_PID=""
REF_TRIGGERER=watchers-reference-triggerer
HOME_DIR=""
mkdir -p "$BUNDLE" "$OUT"

set -a
. ./.env
set +a
export AIRFLOW__CORE__FERNET_KEY="$FERNET_KEY"

cleanup() {
  local status=$?
  if [ "$status" -ne 0 ]; then
    rm -rf "$WORK/.watchers-failed"
    cp -R "$OUT" "$WORK/.watchers-failed" 2>/dev/null || true
    # The CI runner throws the checkout away: keep the dumps where the workflow
    # collects them (/tmp, one level, .txt/.log).
    for file in "$OUT"/*.txt "$OUT"/*.log; do
      [ -f "$file" ] && cp "$file" "/tmp/watchers-$(basename "$file")" 2>/dev/null || true
    done
    $COMPOSE logs --no-color > /tmp/watchers-compose.log 2>&1 || true
    docker logs "$REF_TRIGGERER" > /tmp/watchers-triggerer-reference.log 2>&1 || true
  fi
  docker rm -f "$REF_TRIGGERER" >/dev/null 2>&1 || true
  if [ -n "$TRIGGERER_PID" ]; then
    kill -TERM "$TRIGGERER_PID" 2>/dev/null || true
  fi
  if [ -n "$HOME_DIR" ]; then
    rm -rf "$HOME_DIR"
  fi
  rm -rf "$STAGE"
  $COMPOSE start airflow-dag-processor airflow-scheduler airflow-triggerer >/dev/null 2>&1 || true
}
trap cleanup EXIT

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }

dump() {
  local prefix="$1"
  {
    echo "== dag"
    psql_q "select coalesce(jsonb_agg(jsonb_build_object('dag_id', dag_id, 'is_paused', is_paused) order by dag_id), '[]')::text from dag where dag_id like 'harness_watch%'"
    echo "== trigger"
    psql_q "select coalesce(jsonb_agg(jsonb_build_object('id', id, 'classpath', classpath, 'kwargs', kwargs, 'queue', queue, 'team_name', team_name) order by id), '[]')::text from trigger"
    echo "== asset_watcher"
    psql_q "select coalesce(jsonb_agg(jsonb_build_object('asset', a.name || '|' || a.uri, 'name', aw.name, 'trigger_id', aw.trigger_id) order by a.name, a.uri, aw.trigger_id), '[]')::text from asset_watcher aw join asset a on a.id = aw.asset_id"
    echo "== asset_event"
    psql_q "select coalesce(jsonb_agg(jsonb_build_object('id', e.id, 'asset', a.name || '|' || a.uri, 'extra', e.extra, 'source_task_id', e.source_task_id, 'source_dag_id', e.source_dag_id, 'source_run_id', e.source_run_id, 'source_map_index', e.source_map_index, 'partition_key', e.partition_key) order by e.id), '[]')::text from asset_event e join asset a on a.id = e.asset_id"
    echo "== asset_dag_run_queue"
    psql_q "select coalesce(jsonb_agg(jsonb_build_object('target_dag_id', target_dag_id, 'asset_event_id', asset_event_id) order by target_dag_id, asset_event_id), '[]')::text from asset_dag_run_queue"
  } > "$prefix.txt"
}

run_reference() {
  $COMPOSE run --rm -T --no-deps \
    -e "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST=$BUNDLE_CONFIG" \
    -e AIRFLOW__CORE__LOAD_EXAMPLES=false \
    -e "PYTHONPATH=$BUNDLE_PATH" \
    -v "$BUNDLE:$BUNDLE_PATH" \
    airflow-dag-processor dag-processor --num-runs 1
}

run_rust() {
  AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST="$BUNDLE_CONFIG" \
  RUST_DAGPROC_BUNDLE_ROOT_MAP="{\"$BUNDLE_PATH\": \"$BUNDLE\"}" \
  RUST_DAGPROC_CHILD="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml run --rm -T -i --no-deps -e AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST=$BUNDLE_CONFIG -e AIRFLOW__CORE__LOAD_EXAMPLES=false -e PYTHONPATH=$BUNDLE_PATH -v $PWD/scripts:/scripts:ro -v $WORK:/work:rw -v $BUNDLE:$BUNDLE_PATH --entrypoint python airflow-dag-processor /scripts/dagproc_child.py" \
  RUST_DAGPROC_WORKDIR="$WORK" \
  RUST_DAGPROC_CHILD_WORK=/work \
    target/debug/airflow-dagproc --num-runs 1
}

start_triggerer() {
  local side="$1"
  if [ "$side" = "original" ]; then
    # A one-off triggerer: it needs the harness trigger module on its path, which the shared
    # service does not have. It inherits the reference service environment and volumes.
    $COMPOSE run -d --rm --no-deps --name "$REF_TRIGGERER" \
      -e "PYTHONPATH=$FIXTURES" -v "$FIXTURES:$FIXTURES:ro" \
      airflow-triggerer triggerer >/dev/null
  else
    HOME_DIR="$(mktemp -d)"
    mkdir -p "$HOME_DIR/logs"
    AIRFLOW_HOME="$HOME_DIR" \
    AIRFLOW__LOGGING__BASE_LOG_FOLDER="$HOME_DIR/logs" \
    RUST_TRIGGERER_PYTHON="$PWD/.venv/bin/python" \
    PYTHONPATH="$FIXTURES" \
      sh scripts/run-rust-triggerer.sh > /tmp/watchers-triggerer-native.log 2>&1 &
    TRIGGERER_PID=$!
  fi
}

stop_triggerer() {
  local side="$1"
  if [ "$side" = "original" ]; then
    docker stop "$REF_TRIGGERER" >/dev/null 2>&1 || true
    docker rm -f "$REF_TRIGGERER" >/dev/null 2>&1 || true
  else
    kill -TERM "$TRIGGERER_PID" 2>/dev/null || true
    for _ in $(seq 1 60); do kill -0 "$TRIGGERER_PID" 2>/dev/null || break; sleep 1; done
    TRIGGERER_PID=""
  fi
}

wait_events() {
  local count=0
  for _ in $(seq 1 120); do
    count=$(psql_q "select count(*) from asset_event e join asset a on a.id = e.asset_id where a.name = 'harness_watch_event'")
    if [ "$count" -ge 2 ]; then return 0; fi
    sleep 1
  done
  echo "timed out waiting for the watcher events (have ${count:-0})" >&2
  return 1
}

wait_no_triggers() {
  local count=0
  for _ in $(seq 1 120); do
    count=$(psql_q "select count(*) from trigger")
    if [ "$count" = "0" ]; then return 0; fi
    sleep 1
  done
  echo "timed out waiting for the trigger cleanup (${count:-?} left)" >&2
  return 1
}

run_side() {
  local side="$1"
  sh scripts/db-reset.sh >/dev/null
  $COMPOSE stop airflow-dag-processor airflow-scheduler airflow-triggerer >/dev/null
  rm -rf "${BUNDLE:?}"/*
  cp "$FIXTURES"/*.py "$BUNDLE/"

  if [ "$side" = "original" ]; then run_reference; else run_rust; fi \
    > "$OUT/$side-parse.log" 2>&1
  dump "$OUT/$side-1-parse"

  # The watcher reads this in run() through its asset state store accessors.
  psql_q "insert into asset_state_store (asset_id, key, value, updated_at)
          select id, 'watcher_probe', '\"ready\"', now() from asset
           where name = 'harness_watch_event'
          on conflict (asset_id, key) do update set value = excluded.value" >/dev/null

  start_triggerer "$side"
  wait_events
  dump "$OUT/$side-2-events"

  # Pausing the Dags must remove their watchers on the next parse; the triggerer then has
  # nothing left to run and deletes the unreferenced trigger rows.
  psql_q "update dag set is_paused = true where dag_id like 'harness_watch%'" >/dev/null
  for file in "$BUNDLE"/*.py; do printf '\n# pause pass\n' >> "$file"; done
  if [ "$side" = "original" ]; then run_reference; else run_rust; fi \
    > "$OUT/$side-pause.log" 2>&1
  wait_no_triggers
  stop_triggerer "$side"
  dump "$OUT/$side-3-paused"
}

# The raw trigger and asset_watcher rows, ids included: a second parse of the same files must
# change nothing, whatever processor wrote the first rows.
trigger_state() {
  psql_q "select coalesce(jsonb_agg(jsonb_build_object('id', id, 'classpath', classpath,
            'kwargs', kwargs, 'queue', queue, 'team_name', team_name) order by id), '[]')::text
           from trigger"
  psql_q "select coalesce(jsonb_agg(jsonb_build_object('asset_id', asset_id,
            'trigger_id', trigger_id, 'name', name) order by asset_id, trigger_id), '[]')::text
           from asset_watcher"
}

# Upgrade: one processor parses the bundle, then the OTHER one parses the same unchanged files.
# No trigger or watcher row may be recreated (the second processor sees the same identities and
# writes nothing), which is what a user switching implementations hits.
run_upgrade() {
  local first="$1" second="$2"
  local label="$first-then-$second"
  sh scripts/db-reset.sh >/dev/null
  $COMPOSE stop airflow-dag-processor airflow-scheduler airflow-triggerer >/dev/null
  rm -rf "${BUNDLE:?}"/*
  cp "$FIXTURES"/*.py "$BUNDLE/"

  if [ "$first" = "original" ]; then run_reference; else run_rust; fi \
    > "$OUT/upgrade-$label-first.log" 2>&1
  local before after
  before="$(trigger_state)"
  if [ "$second" = "original" ]; then run_reference; else run_rust; fi \
    > "$OUT/upgrade-$label-second.log" 2>&1
  after="$(trigger_state)"

  if [ "$before" != "$after" ]; then
    echo "watchers: $label recreated trigger rows" >&2
    printf '%s\n' "$before" > "$OUT/upgrade-$label-before.txt"
    printf '%s\n' "$after" > "$OUT/upgrade-$label-after.txt"
    diff "$OUT/upgrade-$label-before.txt" "$OUT/upgrade-$label-after.txt" >&2 || true
    return 1
  fi
  dump "$OUT/upgrade-$label"
}

[ "$MODE" = "rust" ] || { run_side original; run_upgrade original rust; }
[ "$MODE" = "original" ] || { run_side rust; run_upgrade rust original; }

if [ -f "$OUT/original-1-parse.txt" ] && [ -f "$OUT/rust-1-parse.txt" ]; then
  failures=0
  for phase in 1-parse 2-events 3-paused; do
    if .venv/bin/python harness/dagproc/compare-watchers.py \
      "$OUT/original-$phase.txt" "$OUT/rust-$phase.txt" > "$OUT/diff-$phase.txt" 2>&1; then
      echo "watchers: phase $phase matches ($(cat "$OUT/diff-$phase.txt"))"
    else
      cat "$OUT/diff-$phase.txt"
      failures=$((failures + 1))
    fi
  done
  if .venv/bin/python harness/dagproc/compare-watchers.py \
    "$OUT/upgrade-original-then-rust.txt" "$OUT/upgrade-rust-then-original.txt" \
    > "$OUT/diff-upgrade.txt" 2>&1; then
    echo "watchers: upgrade matches ($(cat "$OUT/diff-upgrade.txt"))"
  else
    cat "$OUT/diff-upgrade.txt"
    failures=$((failures + 1))
  fi
  if [ "$failures" -ne 0 ]; then
    echo "watchers: $failures phase(s) differ (logs in $OUT)" >&2
    cp -R "$OUT" "$WORK/.watchers-failed" 2>/dev/null || true
    exit 1
  fi
fi
