#!/usr/bin/env bash
# Snapshot the metadata database of a freshly initialised original stack into crates/airflow-db/seed.sql,
# and build `seed_template` from it: a database the reset copies with CREATE DATABASE … TEMPLATE,
# which is atomic and cannot race a daemon writing during the restore.
#
# Runtime tables are excluded: they belong to a case, not to the seed.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/.."

VOLATILE="job,log,dag_run,dag_run_note,task_instance,task_instance_note,task_reschedule"
VOLATILE="$VOLATILE,xcom_v1,xcom_v2,rtif_v1,rtif_v2,trigger,backfill,backfill_dag_run"
VOLATILE="$VOLATILE,hitl_detail,deadline,deadline_alert,dagrun_asset_event,asset_event"
VOLATILE="$VOLATILE,asset_dag_run_queue,asset_partition_dag_run,task_state_store,asset_state_store"
VOLATILE="$VOLATILE,partitioned_asset_key_log,session,revoked_token,celery_taskmeta,celery_tasksetmeta"
VOLATILE="$VOLATILE,callback,connection_test_request,dag_priority_parsing_request,dag_warning"
VOLATILE="$VOLATILE,import_error,legacy_task_data_owner,job_team,dag_bundle_team"

args=()
IFS=, read -ra tables <<< "$VOLATILE"
for t in "${tables[@]}"; do args+=("--exclude-table-data=public.$t"); done

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
mkdir -p crates/airflow-db
$COMPOSE exec -T postgres pg_dump -U airflow -d airflow --no-owner --no-privileges "${args[@]}" > crates/airflow-db/seed.sql

# Build the template used by db-reset.sh.
$COMPOSE exec -T postgres psql -U airflow -d postgres -X -q -v ON_ERROR_STOP=1 \
  -c "select pg_terminate_backend(pid) from pg_stat_activity where datname = 'seed_template' and pid <> pg_backend_pid()" >/dev/null
$COMPOSE exec -T postgres psql -U airflow -d postgres -X -q -v ON_ERROR_STOP=1 -c "drop database if exists seed_template" >/dev/null
$COMPOSE exec -T postgres psql -U airflow -d postgres -X -q -v ON_ERROR_STOP=1 -c "create database seed_template owner airflow" >/dev/null
$COMPOSE exec -T postgres psql -U airflow -d seed_template -X -q -v ON_ERROR_STOP=1 < crates/airflow-db/seed.sql >/dev/null

ls -lh crates/airflow-db/seed.sql
