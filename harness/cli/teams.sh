#!/usr/bin/env bash
# `airflow teams`: native Rust CLI versus the reference CLI. Prints stdout, stderr and exit status
# of every step, then the teams, the team pools and the audit rows. Uses its own copy of the seed
# database, which no daemon writes to.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

MODE="${1:-original}"
TMP=/tmp/airflow-cli-teams
rm -rf "$TMP"
mkdir -p "$TMP"
FALLBACK="$TMP/fallback.log"
: > "$FALLBACK"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
DB=airflow_cli_teams
psql_admin() { $COMPOSE exec -T postgres psql -U airflow -d postgres -X -q -v ON_ERROR_STOP=1 -c "$1" < /dev/null; }
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d "$DB" -X -q -A -t -v ON_ERROR_STOP=1 -c "$1" < /dev/null; }
trap 'psql_admin "drop database if exists $DB with (force)" >/dev/null 2>&1 || true' EXIT
psql_admin "drop database if exists $DB with (force)" >/dev/null
psql_admin "create database $DB owner airflow template seed_template" >/dev/null

MULTI_TEAM=False
BUNDLES='[{"name":"dags-folder","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{}}]'
# `cli ARGS...`, reading the confirmation from stdin.
cli() {
  local envs=(
    "AIRFLOW__CORE__MULTI_TEAM=$MULTI_TEAM"
    "AIRFLOW__CORE__AUTH_MANAGER=airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
    "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST=$BUNDLES"
  )
  if [ "$MODE" = "--rust" ]; then
    env "${envs[@]}" RUST_FALLBACK_LOG="$FALLBACK" \
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg://airflow:airflow@localhost:15432/$DB" \
      sh scripts/run-rust-cli.sh "$@"
  else
    local args=(-e "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg://airflow:airflow@postgres/$DB")
    local item
    for item in "${envs[@]}"; do args+=(-e "$item"); done
    $COMPOSE exec -T "${args[@]}" airflow-apiserver airflow "$@"
  fi
}
# `run ANSWER ARGS...`
run() {
  local answer="$1" status=0
  shift
  printf '### multi_team=%s answer=%s %s\n' "$MULTI_TEAM" "$answer" "$*"
  printf '%s\n' "$answer" | cli "$@" > "$TMP/out" 2> "$TMP/err" || status=$?
  echo "exit=$status"
  for stream in out err; do
    echo "--- std$stream"
    # Timestamped log lines of the Python CLI are not output of the command.
    grep -Ev '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+Z \[' "$TMP/$stream" || true
  done
}

run - teams create single_team
run - teams list
run - teams verify
run - teams sync
run - teams inspect single_team
run - teams delete single_team --yes

MULTI_TEAM=True
run - teams list
run - teams create team_a
run - teams create team_a
run - teams create ' team_b '
run - teams create ab
run - teams create Team__X
run - teams create '  '
run - teams list
run - teams inspect team_a
run - teams inspect nope
run - teams verify
run n teams delete team_b
run y teams delete team_b
run - teams delete team_b -y
psql_q "insert into connection (conn_id, conn_type, team_name, is_encrypted, is_extra_encrypted)
          values ('team_a_db', 'http', 'team_a', false, false);
        insert into variable (key, val, team_name, is_encrypted)
          values ('team_a_key', 'v', 'team_a', false), ('team_a_other', 'v', 'team_a', false);
        insert into slot_pool (pool, slots, include_deferred, team_name)
          values ('team_a_extra', 1, false, 'team_a');
        insert into dag_bundle (name, active) values ('harness_bundle', true);
        insert into dag_bundle_team (dag_bundle_name, team_name) values ('harness_bundle', 'team_a')"
run - teams inspect team_a
run - teams delete team_a --yes
BUNDLES='[{"name":"one","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{},"team_name":"team_c"},{"name":"two","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{},"team_name":"team_a"}]'
run - teams verify
run - teams sync --dry-run
run - teams sync
run - teams sync
run - teams sync --dry-run
run - teams verify
psql_q "delete from slot_pool where pool = 'default_pool_team_c'"
run - teams verify
run - teams sync
BUNDLES='[{"name":"one","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{},"team_name":"Bad__Name"}]'
run - teams sync
run - teams list

echo '### teams'
psql_q "select name from team order by name"
echo '### team pools'
psql_q "select pool, slots, description, include_deferred, team_name from slot_pool order by pool"
echo '### audit'
psql_q "select event, coalesce(team_name, '-'), owner <> '',
          regexp_replace(regexp_replace(extra, '\"host_name\": \"[^\"]*\"', '\"host_name\": \"H\"'),
                         '\\[''[^'']*airflow''', '[''airflow''')
        from log where event like 'cli_team_%' order by id"

if [ "$MODE" = "--rust" ] && [ -s "$FALLBACK" ]; then
  echo "ported commands fell back to the Python CLI:" >&2
  cat "$FALLBACK" >&2
  exit 1
fi
