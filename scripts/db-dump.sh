#!/usr/bin/env bash
# Prints a deterministic projection of the metadata database (not a full pg_dump).
# Volatile columns (timestamps, uuids, hostnames) are excluded on purpose: they are noise,
# and the behaviour that matters is the set of rows and their states.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/.."

run() { docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml exec -T postgres psql -U airflow -d airflow -X -q -v ON_ERROR_STOP=1 -c "$1"; } < /dev/null

q() { run "COPY ($1) TO STDOUT WITH (FORMAT csv, HEADER true)"; }

q "select dag_id, is_paused, bundle_name, bundle_version, timetable_type, max_active_tasks, max_active_runs from dag order by dag_id"
q "select name, active, version from dag_bundle order by name"
q "select dag_id, version_number, bundle_name from dag_version order by dag_id, version_number"
q "select dag_id, dag_hash from serialized_dag order by dag_id"
q "select job_type, state from job order by job_type"
q "select dag_id, run_id, run_type, state from dag_run order by dag_id, run_id"
q "select dag_id, task_id, run_id, try_number, state, pool from task_instance order by dag_id, task_id, run_id, try_number"
q "select key, dag_result from xcom_v2 order by key"
q "select classpath, queue from trigger order by classpath"
q "select pool, slots, description from slot_pool order by pool"
q "select key, is_encrypted from variable order by key"
q "select conn_id, conn_type from connection order by conn_id"
q "select username, active from ab_user order by username"
q "select event, dag_id, task_id from log order by event, dag_id, task_id"
