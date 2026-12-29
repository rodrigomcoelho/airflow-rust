#!/usr/bin/env bash
# `airflow dags` read commands: native Rust CLI versus the reference CLI. Each side gets the same
# copy of `seed_template` with a few rows added, and prints stdout, stderr and exit status of every
# command plus the audit rows left in `log`.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

MODE="${1:-original}"
TMP="$(mktemp -d)"
FALLBACK="$TMP/fallback.log"
: > "$FALLBACK"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
DB=airflow_cli_dags
psql_admin() { $COMPOSE exec -T postgres psql -U airflow -d postgres -X -q -v ON_ERROR_STOP=1 -c "$1" < /dev/null; }
psql_db() { $COMPOSE exec -T postgres psql -U airflow -d "$DB" -X -q -A -t -v ON_ERROR_STOP=1 "$@"; }
drop_db() { psql_admin "drop database if exists $DB with (force)" >/dev/null; }
trap 'rm -rf "$TMP"; drop_db' EXIT

drop_db
psql_admin "create database $DB owner airflow template seed_template" >/dev/null
psql_db >/dev/null <<'SQL'
insert into dag_run (dag_id, run_id, run_type, state, run_after, logical_date, start_date, end_date, conf)
values
  ('example_bash_operator', 'manual__a', 'manual', 'success', '2026-01-03 00:00:00+00',
   '2026-01-03 00:00:00+00', '2026-01-03 00:00:01.5+00', '2026-01-03 00:01:00+00',
   '{"name": "bob", "n": [1, 2.5, true, null], "u": "é"}'),
  ('example_bash_operator', 'scheduled__b', 'scheduled', 'failed', '2026-01-02 00:00:00+00',
   '2026-01-02 00:00:00+00', null, null, '{}'),
  ('example_bash_operator', 'backfill__c', 'backfill_job', 'success', '2026-01-01 00:00:00+00',
   '2026-01-01 00:00:00+00', null, null, null),
  ('example_bash_operator', 'manual__d', 'manual', 'queued', '2026-01-04 00:00:00+00',
   null, null, null, null);
insert into job (dag_id, state, job_type, start_date, end_date)
values
  (null, 'running', 'SchedulerJob', '2026-01-02 00:00:00+00', null),
  ('example_bash_operator', 'success', 'LocalTaskJob', '2026-01-01 00:00:00.25+00', '2026-01-01 01:00:00+00');
SQL

cli() {
  if [ "$MODE" = "--rust" ]; then
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg://airflow:airflow@localhost:15432/$DB" \
      RUST_FALLBACK_LOG="$FALLBACK" sh scripts/run-rust-cli.sh "$@"
  else
    $COMPOSE exec -T -e "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg://airflow:airflow@postgres/$DB" \
      airflow-apiserver airflow "$@"
  fi
}
run() {
  printf '### %s\n' "$*"
  set +e
  cli "$@" > "$TMP/out" 2> "$TMP/err"
  local status=$?
  set -e
  echo "exit=$status"
  echo '--- stdout'
  grep -Ev '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z \[' "$TMP/out" || true
  echo '--- stderr'
  grep -Ev '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z \[' "$TMP/err" || true
}

for output in table json; do
  run dags details example_bash_operator -o "$output"
  run dags list-runs example_bash_operator -o "$output"
  run dags list-jobs -o "$output"
  run dags list-import-errors -o "$output"
done
run dags details missing_dag
run dags list-runs missing_dag
run dags list-runs example_bash_operator --state success --no-backfill
run dags list-runs example_bash_operator --limit 2
run dags list-runs example_bash_operator -s 2026-01-02 -e 2026-01-02T00:00:00+00:00
run dags list-runs tutorial
run dags list-jobs -d example_bash_operator --state success --limit 1
run dags list-jobs -d missing_dag
run dags state example_bash_operator manual__a
run dags state example_bash_operator scheduled__b
run dags state example_bash_operator 2026-01-01
run dags state example_bash_operator 2026-01-02T00:00:00+00:00
run dags state example_bash_operator nothing
run dags state missing_dag manual__a
run dags next-execution example_bash_operator
run dags next-execution tutorial
run dags next-execution example_complex
run dags next-execution missing_dag

psql_db >/dev/null <<'SQL'
insert into import_error ("timestamp", filename, bundle_name, stacktrace)
values ('2026-01-01 00:00:00+00', 'broken.py', 'dags-folder',
        E'Traceback (most recent call last):\n  File "broken.py", line 1, in <module>\n\timport nothing\nModuleNotFoundError: No module named ''nothing''\n');
SQL
run dags list-import-errors
run dags list-import-errors -o json

# The audit rows, without what names the machine and the path of the executable.
echo '### log'
psql_db -c "
  select event, dag_id, task_id, logical_date, owner <> '',
         regexp_replace(regexp_replace(extra, '\"host_name\": \"[^\"]*\"', 'HOST'), '\[''[^'']*airflow'', ', '[AIRFLOW, ')
    from log where event like 'cli\\_dag%' order by id" < /dev/null

if [ "$MODE" = "--rust" ] && [ -s "$FALLBACK" ]; then
  echo "commands fell back to the original:" >&2
  cat "$FALLBACK" >&2
  exit 1
fi
