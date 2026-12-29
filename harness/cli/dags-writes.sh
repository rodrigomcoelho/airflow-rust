#!/usr/bin/env bash
# `airflow dags` write commands: native Rust CLI versus the reference CLI. Each side gets the same
# copy of `seed_template` and prints stdout and exit status of every command plus the rows left
# behind, `log` included.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

MODE="${1:-original}"
TMP="$(mktemp -d)"
FALLBACK="$TMP/fallback.log"
: > "$FALLBACK"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
DB=airflow_cli_dags_writes
psql_admin() { $COMPOSE exec -T postgres psql -U airflow -d postgres -X -q -v ON_ERROR_STOP=1 -c "$1" < /dev/null; }
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d "$DB" -X -q -A -t -v ON_ERROR_STOP=1 -c "$1" < /dev/null; }
drop_db() { psql_admin "drop database if exists $DB with (force)" >/dev/null; }
trap 'rm -rf "$TMP"; drop_db' EXIT

drop_db
psql_admin "create database $DB owner airflow template seed_template" >/dev/null

# The login name ends up in the output and in the rows: give both sides the same one.
cli() {
  if [ "$MODE" = "--rust" ]; then
    LOGNAME=harness AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg://airflow:airflow@localhost:15432/$DB" \
      RUST_FALLBACK_LOG="$FALLBACK" sh scripts/run-rust-cli.sh "$@"
  else
    $COMPOSE exec -T -e LOGNAME=harness \
      -e "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg://airflow:airflow@postgres/$DB" \
      airflow-apiserver airflow "$@"
  fi
}
# The clock, in ids and columns.
mask_time() { sed -E 's/[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+(\+00:00|Z)/<time>/g'; }
run() {
  printf '### %s\n' "$*"
  set +e
  cli "$@" > "$TMP/out" 2> "$TMP/err"
  local status=$?
  set -e
  echo "exit=$status"
  echo '--- stdout'
  { grep -Ev '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z \[' "$TMP/out" || true; } | mask_time
  # The stderr of a failure is compared by exit status only: it ends in a Python traceback.
  if [ "$status" != 0 ]; then tail -n 1 "$TMP/err"; fi
}

run dags pause example_bash_operator
run dags unpause example_bash_operator
run dags unpause example_bash_operator
run dags unpause example_bash_operator -o json
run dags pause example_bash_operator -o json
run dags pause missing_dag
run dags unpause '^example_bash' --treat-dag-id-as-regex --yes
run dags pause '^example_bash' --treat-dag-id-as-regex -y -o json
run dags pause nothing_matches --treat-dag-id-as-regex
run dags trigger example_bash_operator -r harness_plain
run dags trigger example_bash_operator --run-id=harness_conf -o json \
  -c '{"b": 1, "a": [true, null, "x"], "password": "hunter2"}'
run dags trigger tutorial
run dags trigger tutorial --conf='{}' -r harness_empty

state() {
  echo "### $1"
  psql_q "
    select 'dag', dag_id, is_paused, is_draining from dag
     where dag_id in ('example_bash_operator', 'example_bash_decorator', 'tutorial') order by dag_id;
    select 'run', dag_id, regexp_replace(run_id, '__.*', '__<time>'), state, run_type, triggered_by,
           triggering_user_name, conf, logical_date, data_interval_start, data_interval_end,
           queued_at is not null, run_after is not null, clear_number, bundle_version,
           partition_key, log_template_id, created_dag_version_id is not null,
           context_carrier is not null
      from dag_run order by dag_id, 3;
    select 'ti', dag_id, regexp_replace(run_id, '__.*', '__<time>'), task_id, state, try_number,
           max_tries, pool, pool_slots, queue, priority_weight, operator
      from task_instance order by dag_id, 3, task_id"
}
state 'after triggers'
run dags delete example_bash_operator --yes
run dags delete tutorial -y
run dags delete missing_dag -y
state 'after deletes'

echo '### log'
psql_q "
  select event, dag_id, task_id, logical_date, owner,
         regexp_replace(regexp_replace(extra, '\"host_name\": \"[^\"]*\"', 'HOST'), '\[''[^'']*airflow'', ', '[AIRFLOW, ')
    from log where event like 'cli\\_dag%' order by id"

# The refused delete is the only command the original answers.
if [ "$MODE" = "--rust" ] && [ "$(cat "$FALLBACK")" != "dags delete missing_dag -y" ]; then
  echo "unexpected fallbacks:" >&2
  cat "$FALLBACK" >&2
  exit 1
fi
