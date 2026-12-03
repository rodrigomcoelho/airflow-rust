#!/usr/bin/env bash
# Projection of the canary's execution state. No timestamps: they are noise for this contract.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../../.."
run() { docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml exec -T postgres psql -U airflow -d airflow -X -q -v ON_ERROR_STOP=1 -c "$1"; } < /dev/null
q() { run "COPY ($1) TO STDOUT WITH (FORMAT csv, HEADER true)"; }

q "select run_id, run_type, state from dag_run where dag_id = 'canary' order by run_id"
q "select task_id, try_number, state from task_instance where dag_id = 'canary' order by task_id, try_number"
q "select key, value::text from xcom_v2 x join task_instance t on t.id = x.task_instance_id where t.dag_id = 'canary' order by key, value::text"
