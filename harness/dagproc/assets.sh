#!/usr/bin/env bash
# A/B gate for the asset-definition writes of the Dag processor (DP-01): the reference 3.4.1
# Dag processor and `airflow-dagproc` run the same three phases against the same seeded
# metadata database, each on its own isolated Dag bundle:
#
#   1. first parse: two Dag files with scheduled assets, an alias, name/URI refs, task
#      inlets/outlets with access control, and a name/URI conflict;
#   2. edit: one file drops an asset, a name ref and a URI ref, and adds another asset;
#   3. delete: one file disappears (its Dag is only marked stale).
#
# After each phase every asset table is dumped with ids resolved to names, so the two runs can
# be compared row for row. The scheduler is stopped: `_update_asset_orphanage` runs there, and
# it is SC4 scope, not the Dag processor's.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(pwd)/harness/dagproc"
FIXTURES="$WORK/fixtures/assets"
STAGE="$(mktemp -d "$WORK/.assets.XXXXXX")"
BUNDLE="$STAGE/bundle"
OUT="$STAGE/out"
BUNDLE_PATH=/opt/airflow/harness-assets
BUNDLE_CONFIG="[{\"name\":\"harness-assets\",\"classpath\":\"airflow.dag_processing.bundles.local.LocalDagBundle\",\"kwargs\":{\"path\":\"$BUNDLE_PATH\"}}]"
mkdir -p "$BUNDLE" "$OUT"

cleanup() {
  local status=$?
  if [ "$status" -ne 0 ]; then
    rm -rf "$WORK/.assets-failed"
    cp -R "$OUT" "$WORK/.assets-failed" 2>/dev/null || true
  fi
  rm -rf "$STAGE"
  $COMPOSE start airflow-dag-processor airflow-scheduler >/dev/null 2>&1 || true
}
trap cleanup EXIT

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }

dump() {
  local prefix="$1"
  {
    echo "== asset"
    psql_q "select coalesce(jsonb_agg(jsonb_build_object('name', name, 'uri', uri, 'group', \"group\", 'extra', extra) order by name, uri), '[]')::text from asset where name like 'harness%' or uri like 's3://harness/%'"
    echo "== asset_alias"
    psql_q "select coalesce(jsonb_agg(jsonb_build_object('name', name, 'group', \"group\") order by name), '[]')::text from asset_alias where name like 'harness%'"
    echo "== asset_active"
    psql_q "select coalesce(jsonb_agg(jsonb_build_object('name', name, 'uri', uri) order by name, uri), '[]')::text from asset_active where name like 'harness%' or uri like 's3://harness/%'"
    echo "== dag_schedule_asset_reference"
    psql_q "select coalesce(jsonb_agg(jsonb_build_object('dag', r.dag_id, 'asset', a.name || '|' || a.uri, 'producer_teams', r.allow_producer_teams, 'allow_global', r.allow_global_producers) order by r.dag_id, a.name, a.uri), '[]')::text from dag_schedule_asset_reference r join asset a on a.id = r.asset_id where r.dag_id like 'harness%'"
    echo "== dag_schedule_asset_alias_reference"
    psql_q "select coalesce(jsonb_agg(jsonb_build_object('dag', r.dag_id, 'alias', al.name) order by r.dag_id, al.name), '[]')::text from dag_schedule_asset_alias_reference r join asset_alias al on al.id = r.alias_id where r.dag_id like 'harness%'"
    echo "== dag_schedule_asset_name_reference"
    psql_q "select coalesce(jsonb_agg(jsonb_build_object('dag', dag_id, 'name', name) order by dag_id, name), '[]')::text from dag_schedule_asset_name_reference where dag_id like 'harness%'"
    echo "== dag_schedule_asset_uri_reference"
    psql_q "select coalesce(jsonb_agg(jsonb_build_object('dag', dag_id, 'uri', uri) order by dag_id, uri), '[]')::text from dag_schedule_asset_uri_reference where dag_id like 'harness%'"
    echo "== task_inlet_asset_reference"
    psql_q "select coalesce(jsonb_agg(jsonb_build_object('dag', r.dag_id, 'task', r.task_id, 'asset', a.name || '|' || a.uri) order by r.dag_id, r.task_id, a.name, a.uri), '[]')::text from task_inlet_asset_reference r join asset a on a.id = r.asset_id where r.dag_id like 'harness%'"
    echo "== task_outlet_asset_reference"
    psql_q "select coalesce(jsonb_agg(jsonb_build_object('dag', r.dag_id, 'task', r.task_id, 'asset', a.name || '|' || a.uri, 'consumer_teams', r.allow_consumer_teams, 'allow_global', r.allow_global_consumers) order by r.dag_id, r.task_id, a.name, a.uri), '[]')::text from task_outlet_asset_reference r join asset a on a.id = r.asset_id where r.dag_id like 'harness%'"
    echo "== asset_id"
    psql_q "select coalesce(jsonb_agg(jsonb_build_object('id', id, 'key', name || '|' || uri) order by id), '[]')::text from asset where name like 'harness%' or uri like 's3://harness/%'"
    echo "== dag asset_expression"
    psql_q "select coalesce(jsonb_agg(jsonb_build_object('dag', dag_id, 'is_null', asset_expression is null, 'text', asset_expression::text) order by dag_id), '[]')::text from dag where dag_id like 'harness%'"
  } > "$prefix.txt"
}

run_reference() {
  $COMPOSE run --rm -T --no-deps \
    -e "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST=$BUNDLE_CONFIG" \
    -e AIRFLOW__CORE__LOAD_EXAMPLES=false \
    -v "$BUNDLE:$BUNDLE_PATH" \
    airflow-dag-processor dag-processor --num-runs 1
}

run_rust() {
  AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST="$BUNDLE_CONFIG" \
  RUST_DAGPROC_BUNDLE_ROOT_MAP="{\"$BUNDLE_PATH\": \"$BUNDLE\"}" \
  RUST_DAGPROC_CHILD="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml run --rm -T -i --no-deps -e AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST=$BUNDLE_CONFIG -e AIRFLOW__CORE__LOAD_EXAMPLES=false -v $PWD/scripts:/scripts:ro -v $WORK:/work:rw -v $BUNDLE:$BUNDLE_PATH --entrypoint python airflow-dag-processor /scripts/dagproc_child.py" \
  RUST_DAGPROC_WORKDIR="$WORK" \
  RUST_DAGPROC_CHILD_WORK=/work \
    target/debug/airflow-dagproc --num-runs 1
}

start_bundle() {
  rm -rf "$BUNDLE"/*
  cp "$FIXTURES/harness_assets.py" "$FIXTURES/harness_conflicts.py" "$FIXTURES/harness_second.py" "$BUNDLE/"
}

sh scripts/db-reset.sh >/dev/null
$COMPOSE stop airflow-dag-processor airflow-scheduler >/dev/null

start_bundle
run_reference > "$OUT/reference-1.log" 2>&1
dump "$OUT/reference-1"
cp "$FIXTURES/harness_assets_edited.py" "$BUNDLE/harness_assets.py"
run_reference > "$OUT/reference-2.log" 2>&1
dump "$OUT/reference-2"
rm "$BUNDLE/harness_second.py"
run_reference > "$OUT/reference-3.log" 2>&1
dump "$OUT/reference-3"

sh scripts/db-reset.sh >/dev/null
$COMPOSE stop airflow-dag-processor airflow-scheduler >/dev/null

start_bundle
run_rust > "$OUT/rust-1.log" 2>&1
dump "$OUT/rust-1"
cp "$FIXTURES/harness_assets_edited.py" "$BUNDLE/harness_assets.py"
run_rust > "$OUT/rust-2.log" 2>&1
dump "$OUT/rust-2"
rm "$BUNDLE/harness_second.py"
run_rust > "$OUT/rust-3.log" 2>&1
dump "$OUT/rust-3"

failures=0
for phase in 1 2 3; do
  if .venv/bin/python harness/dagproc/compare-assets.py \
    "$OUT/reference-$phase.txt" "$OUT/rust-$phase.txt" > "$OUT/diff-$phase.txt" 2>&1; then
    echo "assets: phase $phase matches"
    echo "  asset_active: $(grep -A1 '^== asset_active$' "$OUT/reference-$phase.txt" | tail -1)"
  else
    cat "$OUT/diff-$phase.txt"
    failures=$((failures + 1))
  fi
done
if [ "$failures" -ne 0 ]; then
  echo "assets: $failures phase(s) differ (logs in $OUT)" >&2
  cp -R "$OUT" "$WORK/.assets-failed" 2>/dev/null || true
  exit 1
fi
