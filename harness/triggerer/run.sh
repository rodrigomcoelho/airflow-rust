#!/usr/bin/env bash
# W5: a deferred task is resumed by the native triggerer. The original scheduler and worker stay in
# place; only the triggerer is swapped, and the canary golden must not move.
set -Eeuo pipefail
trap 'echo "$0: line $LINENO failed: $BASH_COMMAND" >&2' ERR
exec < /dev/null
cd "$(dirname "$0")/../.."

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
HOME_DIR="$(mktemp -d)"
TRIGGERER_PID=""
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }

cleanup() {
  pkill -f "airflow-triggerer" 2>/dev/null || true
  $COMPOSE start airflow-triggerer >/dev/null 2>&1 || true
  rm -rf "$HOME_DIR"
}
trap cleanup EXIT

sh scripts/db-reset.sh >/dev/null
if [ "$MODE" = "--rust" ]; then
  $COMPOSE stop airflow-triggerer >/dev/null
  # hostname_callable is looked up like 3.4.1 does: the Airflow config folder and the
  # plugins folder are importable. The fixture returns the name the API container reaches.
  mkdir -p "$HOME_DIR/config"
  cp harness/triggerer/fixtures/harness_hostname.py "$HOME_DIR/config/"
  AIRFLOW_HOME="$HOME_DIR" \
    AIRFLOW__LOGGING__BASE_LOG_FOLDER="$HOME_DIR/logs" \
    RUST_TRIGGERER_PYTHON="$PWD/.venv/bin/python" \
    HOSTNAME=host.docker.internal \
    TRIGGER_FIXTURE_DIR="$PWD/logs/trigger_fixture" \
    PYTHONPATH="$PWD/dags" \
    AIRFLOW__TRIGGERER__RUNNER_HEALTH_CHECK_THRESHOLD=4 \
    AIRFLOW__CORE__HOSTNAME_CALLABLE=harness_hostname.get_hostname \
    sh scripts/run-rust-triggerer.sh > /tmp/triggerer-native.log 2>&1 &
  TRIGGERER_PID=$!
  export TRIGGERER_LOG_BASE="$HOME_DIR/logs"
  for _ in $(seq 1 30); do
    [ "$(psql_q "select count(*) from job where job_type = 'TriggererJob' and state = 'running'")" = "1" ] && break
    sleep 1
  done
else
  export TRIGGERER_LOG_BASE="$PWD/logs"
fi

CANARY_SKIP_RESET=1 sh harness/canary/run.sh http://localhost:8080 "$(cat .dev-token)" > /tmp/triggerer-canary.txt
diff /tmp/triggerer-canary.txt harness/canary/expected.txt && echo "CANARY MATCHES"

# The trigger row is gone once no task is deferred; the job row is alive.
for _ in $(seq 1 30); do
  triggers=$(psql_q "select count(*) from trigger")
  [ "$triggers" = "0" ] && break
  sleep 1
done
printf 'triggers=%s\n' "$triggers"
printf 'alive=%s\n' \
  "$(psql_q "select (latest_heartbeat > now() - interval '30 seconds')::text from job where job_type = 'TriggererJob' and state = 'running' order by id desc limit 1")"
printf 'ti=%s|try=%s\n' \
  "$(psql_q "select state from task_instance where dag_id = 'canary' and run_id = 'canary_manual_1' and task_id = 'deferrable'")" \
  "$(psql_q "select try_number from task_instance where dag_id = 'canary' and run_id = 'canary_manual_1' and task_id = 'deferrable'")"

sh harness/triggerer/semantics.sh "$MODE" "$TRIGGERER_PID"
