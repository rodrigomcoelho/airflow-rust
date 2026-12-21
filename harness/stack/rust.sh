#!/usr/bin/env bash
# The packaged Rust stack: build the image, bring `docker-compose.yaml` up, check every healthcheck
# and run the canary end to end (scheduler + worker + triggerer + Execution API + dag-processor).
#
# It uses host port 8080, so it stops the reference stack first and restarts it on exit.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

ORIGINAL="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
RUST="docker compose -p airflow-rust -f docker-compose.yaml -f compose.build.yaml"
BASE="http://localhost:8080"
TOKEN="$(cat .dev-token)"

cleanup() {
  $RUST down --remove-orphans >/dev/null 2>&1 || true
  $ORIGINAL up -d >/dev/null 2>&1 || true
}
trap cleanup EXIT

$RUST build
$ORIGINAL stop >/dev/null
# Fresh metadata database: the init path is part of what this smoke proves.
$RUST down -v >/dev/null 2>&1 || true
$RUST up -d

for _ in $(seq 1 180); do
  healthy=$($RUST ps --format '{{.Service}} {{.Health}}' | grep -c ' healthy' || true)
  [ "$healthy" = "7" ] && break
  sleep 5
done
$RUST ps --format '{{.Service}} {{.State}} {{.Health}}'

health() {
  curl -sS -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $TOKEN" "$BASE$1"
}
echo "version=$(health /api/v2/version) health=$(health /api/v2/monitor/health)"

# Unported CLI commands: the image has no host `run-original-cli.sh`, so the fallback must run
# the image Python CLI with one `RUST_FALLBACK_LOG` line per invocation. Compare each command with
# the image's own `python3.13 -m airflow` (provider versions move with the base image tag).
CLI_LOG=/tmp/airflow-cli-fallback.log
cli_case() {
  local name="$1"
  local code status direct_status
  shift
  code=$(sed -n 's/^status.code = //p' "harness/cli/rust/app-cases/$name.toml")
  set +e
  $RUST exec -T -e "RUST_FALLBACK_LOG=$CLI_LOG" airflow-apiserver airflow "$@" \
    > "/tmp/cli-$name.stdout" 2> "/tmp/cli-$name.stderr"
  status=$?
  $RUST exec -T airflow-apiserver python3.13 -m airflow "$@" \
    > "/tmp/cli-$name.direct.stdout" 2> "/tmp/cli-$name.direct.stderr"
  direct_status=$?
  set -e
  diff -u "/tmp/cli-$name.direct.stdout" "/tmp/cli-$name.stdout" >&2
  diff -u "/tmp/cli-$name.direct.stderr" "/tmp/cli-$name.stderr" >&2
  if [ "$status" != "$code" ] || [ "$direct_status" != "$code" ]; then
    echo "airflow $* exited $status (direct $direct_status), want $code" >&2
    exit 1
  fi
}
$RUST exec -T airflow-apiserver rm -f "$CLI_LOG"
cli_case providers-list providers list
cli_case plugins-list plugins list
cli_case users-create-incomplete users create --username x
cli_case jobs-check-local jobs check --local
$RUST exec -T airflow-apiserver cat "$CLI_LOG" > /tmp/cli-packaged-fallback.log
printf '%s\n' \
  'providers list' \
  'plugins list' \
  'users create --username x' \
  'jobs check --local' | diff -u - /tmp/cli-packaged-fallback.log

for _ in $(seq 1 120); do
  [ "$(curl -sS -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $TOKEN" \
    "$BASE/api/v2/dags/canary")" = "200" ] && break
  sleep 5
done

$RUST exec -T postgres psql -U airflow -d airflow -X -A -t \
  -c "select count(*) from dag where dag_id = 'canary'" < /dev/null

curl -sS -o /dev/null -X PATCH -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"is_paused":false}' "$BASE/api/v2/dags/canary"
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"stack_smoke","logical_date":"2026-11-22T00:00:00Z"}' \
  "$BASE/api/v2/dags/canary/dagRuns"

for _ in $(seq 1 90); do
  state=$($RUST exec -T postgres psql -U airflow -d airflow -X -A -t \
    -c "select state from dag_run where dag_id = 'canary' and run_id = 'stack_smoke'" < /dev/null)
  if [ "$state" = "success" ] || [ "$state" = "failed" ]; then break; fi
  sleep 5
done
echo "run=$state"
$RUST exec -T postgres psql -U airflow -d airflow -X -A -t \
  -c "select task_id || '|' || state || '|' || try_number from task_instance
       where dag_id = 'canary' and run_id = 'stack_smoke' order by task_id" < /dev/null
[ "$state" = "success" ]
