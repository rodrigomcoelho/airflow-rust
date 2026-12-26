#!/usr/bin/env bash
# `callback` rows: the dag-processor claims the requests the scheduler/worker leave and runs them
# through the reference's `_execute_callbacks` (DAG success/failure callbacks).
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
WORK="$(mktemp -d "$(pwd)/harness/dagproc/.callbacks.XXXXXX")"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
cleanup() {
  rm -rf "$WORK"
  rm -f dags/callback_probe.py logs/callback_probe.txt
  $COMPOSE start airflow-dag-processor >/dev/null 2>&1 || true
}
trap cleanup EXIT

# The probe must exist before the reset: the restarted dag-processor parses it with the seed.
cp harness/dagproc/fixtures/callback_probe.py dags/callback_probe.py
sh scripts/db-reset.sh >/dev/null
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from dag where dag_id = 'callback_probe'")" = "1" ] && break
  sleep 2
done
$COMPOSE stop airflow-dag-processor >/dev/null
rm -f logs/callback_probe.txt

cat > /tmp/callback-probe.py <<'PY'
from airflow.callbacks.callback_requests import DagCallbackRequest
from airflow.callbacks.database_callback_sink import DatabaseCallbackSink
from airflow.utils.session import create_session

request = DagCallbackRequest(
    filepath="callback_probe.py",
    dag_id="callback_probe",
    run_id="cb_1",
    bundle_name="dags-folder",
    bundle_version=None,
    context_from_server=None,
    is_failure_callback=False,
    msg="success",
)
with create_session() as session:
    DatabaseCallbackSink().send(callback=request, session=session)
PY
$COMPOSE exec -T airflow-apiserver python3.13 - < /tmp/callback-probe.py

if [ "$MODE" = "--rust" ]; then
  ROOTS="$(mktemp -d "$WORK/roots.XXXXXX")"
  ROOTS_MAP="$(sh harness/lib/dagproc-roots.sh "$ROOTS")"
  RUST_DAGPROC_BUNDLE_ROOT_MAP="$ROOTS_MAP" \
  RUST_DAGPROC_CHILD="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml run --rm -T -i --no-deps -v $PWD/scripts:/scripts:ro -v $WORK:/work:rw --entrypoint python3.13 airflow-dag-processor /scripts/dagproc_child.py" \
  RUST_DAGPROC_WORKDIR="$WORK" \
  RUST_DAGPROC_CHILD_WORK=/work \
    target/debug/airflow-dagproc --num-runs 1 > /tmp/dagproc-callbacks.log 2>&1 || {
    tail -20 /tmp/dagproc-callbacks.log; exit 1; }
  grep -q "callback group(s)" /tmp/dagproc-callbacks.log || {
    echo "the native pass did not claim the callback" >&2; exit 1; }
else
  $COMPOSE start airflow-dag-processor >/dev/null
  for _ in $(seq 1 60); do
    [ -f logs/callback_probe.txt ] && break
    sleep 2
  done
  $COMPOSE stop airflow-dag-processor >/dev/null
fi

printf '### callback\n'
cat logs/callback_probe.txt 2>/dev/null || echo missing
printf '### rows\n'
psql_q "select count(*) from callback where type = 'dag_processor'"
printf '### dag\n'
psql_q "select count(*) from dag where dag_id = 'callback_probe'"
