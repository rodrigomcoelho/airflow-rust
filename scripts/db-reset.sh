#!/usr/bin/env bash
# Reset the metadata database by copying `seed_template` (built by scripts/make-seed.sh).
# CREATE DATABASE … TEMPLATE is atomic: no daemon can write half a schema, and it takes < 1 s.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/.."

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_admin() { $COMPOSE exec -T postgres psql -U airflow -d postgres -X -q -v ON_ERROR_STOP=1 -c "$1"; }

# Stop the daemons before the swap: a Dag processor still running reads the template's old
# `last_parsed_time`, marks the Dags stale, and they answer 404 until the new one parses them.
# They also own the `job` rows, so they must start again after the swap to re-register.
$COMPOSE stop airflow-scheduler airflow-dag-processor airflow-triggerer >/dev/null

psql_admin "alter database airflow with allow_connections false" 2>/dev/null || true
psql_admin "select pg_terminate_backend(pid) from pg_stat_activity where datname = 'airflow' and pid <> pg_backend_pid()" >/dev/null
for _ in 1 2 3; do
  psql_admin "drop database if exists airflow" 2>/dev/null && break
  sleep 1
  psql_admin "select pg_terminate_backend(pid) from pg_stat_activity where datname = 'airflow' and pid <> pg_backend_pid()" >/dev/null
done
psql_admin "create database airflow owner airflow template seed_template"
# `restart`, not `start`: `start` also runs the exited `airflow-init` dependency again.
$COMPOSE restart airflow-scheduler airflow-dag-processor airflow-triggerer >/dev/null

# A cold Docker start occasionally takes minutes; retry the daemon restart once before failing.
for attempt in 1 2; do
  for _ in $(seq 1 120); do
    body=$(curl -s -m 2 http://localhost:8080/api/v2/monitor/health || true)
    case "$body" in
      *'"scheduler":{"status":"healthy"'*'"triggerer":{"status":"healthy"'*'"dag_processor":{"status":"healthy"'*)
        # Keep the sequence at max(id) so no scheduler reuses a `job` id.
        $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -v ON_ERROR_STOP=1 -c \
          "select setval('job_id_seq', greatest((select coalesce(max(id), 1) from job), (select last_value from job_id_seq)), true)" >/dev/null
        echo "database reset from seed_template"; exit 0 ;;
    esac
    sleep 1
  done
  [ "$attempt" = "1" ] && $COMPOSE restart airflow-scheduler airflow-dag-processor airflow-triggerer >/dev/null
done
echo "daemons did not report healthy after reset: ${body:-<no response>}" >&2
exit 1
