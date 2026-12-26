#!/usr/bin/env bash
# Pools, Variables and Connections admin commands: native Rust CLI versus the reference CLI.
# Runs the same command corpus against a freshly reset metadata database and prints stdout, stderr
# and exit status for every step, plus the rows left in the database.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

MODE="${1:-original}"
TMP=/tmp/airflow-cli-admin
rm -rf "$TMP"
mkdir -p "$TMP"
HOST_TMP="$PWD/config/cli-admin-tmp"
rm -rf "$HOST_TMP"
mkdir -p "$HOST_TMP"
chmod 777 "$HOST_TMP"
if [ "$MODE" = "--rust" ]; then
  ARG_TMP="$HOST_TMP"
else
  ARG_TMP=/opt/airflow/config/cli-admin-tmp
fi
FALLBACK="$TMP/fallback.log"
: > "$FALLBACK"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
DB=airflow_cli_admin
FRESH_DB=airflow_cli_fresh
FK_DB=airflow_cli_fk
DUP_DB=airflow_cli_dup
SCHEMA_DB=airflow_cli_schema
PATH_DB=airflow_cli_path
ORIG_DSN="postgresql+psycopg://airflow:airflow@postgres/$DB"
RUST_DSN="postgresql+psycopg://airflow:airflow@localhost:15432/$DB"
FRESH_DSN="postgresql+psycopg://airflow:airflow@postgres/$FRESH_DB"
psql_admin() { $COMPOSE exec -T postgres psql -U airflow -d postgres -X -q -v ON_ERROR_STOP=1 -c "$1" < /dev/null; }
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d "$DB" -X -q -A -t -c "$1" < /dev/null; }
psql_db() { $COMPOSE exec -T postgres psql -U airflow -d "$1" -X -q -A -t -c "$2" < /dev/null; }
psql_file() { $COMPOSE exec -T postgres psql -U airflow -d "$1" -X -q -v ON_ERROR_STOP=1 < "$2" > /dev/null; }
drop_isolated() {
  local db="$1"
  psql_admin "select pg_terminate_backend(pid) from pg_stat_activity where datname = '$db' and pid <> pg_backend_pid()" >/dev/null 2>&1 || true
  psql_admin "drop database if exists $db" >/dev/null 2>&1 || true
}
create_isolated() {
  local db="$1"
  drop_isolated "$db"
  psql_admin "create database $db owner airflow" >/dev/null
}
trap 'rm -rf "$HOST_TMP"; drop_isolated "$DB"; drop_isolated "$FRESH_DB"; drop_isolated "$FK_DB"; drop_isolated "$DUP_DB"; drop_isolated "$SCHEMA_DB"; drop_isolated "$PATH_DB"' EXIT
cli_db_vars() {
  local db="$1"
  local assignment="$2"
  local query="$3"
  shift 3
  if [ "$MODE" = "--rust" ]; then
    local envs=()
    if [ -n "$assignment" ]; then envs+=("$assignment"); fi
    env ${envs[@]+"${envs[@]}"} \
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg://airflow:airflow@localhost:15432/$db$query" \
      RUST_FALLBACK_LOG="$FALLBACK" sh scripts/run-rust-cli.sh "$@"
  else
    local args=(-e "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg://airflow:airflow@postgres/$db$query")
    if [ -n "$assignment" ]; then args+=(-e "$assignment"); fi
    $COMPOSE exec -T ${args[@]+"${args[@]}"} airflow-apiserver airflow "$@"
  fi
}
cli_db() {
  local db="$1"
  shift
  if [ "$MODE" = "--rust" ]; then
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg://airflow:airflow@localhost:15432/$db" \
      RUST_FALLBACK_LOG="$FALLBACK" sh scripts/run-rust-cli.sh "$@"
  else
    $COMPOSE exec -T -e "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg://airflow:airflow@postgres/$db" \
      airflow-apiserver airflow "$@"
  fi
}
cli() {
  cli_db "$DB" "$@"
}
run_db() {
  local name="$1"
  local db="$2"
  shift 2
  printf '### %s\n' "$name"
  set +e
  cli_db "$db" "$@" > "$TMP/out" 2> "$TMP/err"
  local status=$?
  set -e
  strip_logs "$TMP/out"
  strip_logs "$TMP/err"
  normalize_paths "$TMP/out"
  normalize_paths "$TMP/err"
  normalize_dsn "$TMP/out"
  normalize_dsn "$TMP/err"
  echo "exit=$status"
  echo '--- stdout'
  cat "$TMP/out"
  echo '--- stderr'
  cat "$TMP/err"
}
run_quiet_db() {
  local name="$1"
  local db="$2"
  shift 2
  printf '### %s\n' "$name"
  set +e
  cli_db "$db" "$@" > "$TMP/out" 2> "$TMP/err"
  local status=$?
  set -e
  echo "exit=$status"
}
run_db_vars() {
  local name="$1"
  local db="$2"
  local assignment="$3"
  local query="$4"
  shift 4
  printf '### %s\n' "$name"
  set +e
  cli_db_vars "$db" "$assignment" "$query" "$@" > "$TMP/out" 2> "$TMP/err"
  local status=$?
  set -e
  strip_logs "$TMP/out"
  strip_logs "$TMP/err"
  normalize_paths "$TMP/out"
  normalize_paths "$TMP/err"
  normalize_dsn "$TMP/out"
  normalize_dsn "$TMP/err"
  echo "exit=$status"
  echo '--- stdout'
  cat "$TMP/out"
  echo '--- stderr'
  cat "$TMP/err"
}
run() {
  local name="$1"
  shift
  printf '### %s\n' "$name"
  set +e
  cli "$@" > "$TMP/out" 2> "$TMP/err"
  local status=$?
  set -e
  strip_logs "$TMP/out"
  strip_logs "$TMP/err"
  normalize_paths "$TMP/out"
  normalize_paths "$TMP/err"
  normalize_dsn "$TMP/out"
  normalize_dsn "$TMP/err"
  echo "exit=$status"
  echo '--- stdout'
  cat "$TMP/out"
  echo '--- stderr'
  cat "$TMP/err"
}
run_env() {
  local name="$1"
  local assignment="$2"
  shift 2
  printf '### %s\n' "$name"
  set +e
  if [ "$MODE" = "--rust" ]; then
    env "$assignment" AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="$RUST_DSN" RUST_FALLBACK_LOG="$FALLBACK" \
      sh scripts/run-rust-cli.sh "$@" > "$TMP/out" 2> "$TMP/err"
  else
    $COMPOSE exec -T -e "$assignment" -e "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=$ORIG_DSN" \
      airflow-apiserver airflow "$@" > "$TMP/out" 2> "$TMP/err"
  fi
  local status=$?
  set -e
  strip_logs "$TMP/out"
  strip_logs "$TMP/err"
  normalize_paths "$TMP/out"
  normalize_paths "$TMP/err"
  normalize_dsn "$TMP/out"
  normalize_dsn "$TMP/err"
  echo "exit=$status"
  echo '--- stdout'
  cat "$TMP/out"
  echo '--- stderr'
  cat "$TMP/err"
}
strip_logs() {
  python3 - "$1" <<'PY'
import re, sys

path = sys.argv[1]
data = open(path, "rb").read()
data = re.sub(rb"(?m)^\d{4}-\d{2}-\d{2}T[\d:.]+Z \[[^\n]*\n", b"", data)
open(path, "wb").write(data)
PY
}
normalize_paths() {
  sed "s|${ARG_TMP}|<TMP>|g" "$1" > "$1.tmp" && mv "$1.tmp" "$1"
}
normalize_dsn() {
  sed -E 's#@(postgres|localhost:15432)/#@<dbhost>/#g' "$1" > "$1.tmp" && mv "$1.tmp" "$1"
}
cat_file() {
  local path="$1"
  printf '### file %s bytes=%s\n' "$(basename "$path")" "$(wc -c < "$path" | tr -d ' ')"
  cat "$path"
  echo
  echo '### eof'
}
schema_dump() {
  $COMPOSE exec -T postgres pg_dump -U airflow -d "$1" --schema-only --no-owner --no-privileges \
    < /dev/null | sed -E '/^\\(restrict|unrestrict) /d'
}
seed_state() {
  psql_db "$1" "
    select 'pool|' || id || '|' || pool || '|' || slots || '|' || description || '|'
           || include_deferred || '|' || coalesce(team_name, '<null>') from slot_pool order by id;
    select 'log|' || id || '|' || filename || '|' || elasticsearch_id from log_template order by id;
    select 'core|' || version_num from alembic_version order by 1;
    select 'fab|' || version_num from alembic_version_fab order by 1;
    select 'user|' || count(*) from ab_user;
    select 'role|' || count(*) from ab_role;
    select 'perm|' || count(*) from ab_permission;
    select 'view|' || count(*) from ab_view_menu;
    select 'pv|' || count(*) from ab_permission_view;
    select 'pvr|' || count(*) from ab_permission_view_role;
    select 'seq_pool|' || last_value || '|' || is_called from slot_pool_id_seq;
    select 'seq_log|' || last_value || '|' || is_called from log_template_id_seq;"
}
reference_migrate() {
  local db="$1"
  local assignment="${2:-}"
  local query="${3:-}"
  local args=(-e "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg://airflow:airflow@postgres/$db$query")
  if [ -n "$assignment" ]; then args+=(-e "$assignment"); fi
  $COMPOSE exec -T ${args[@]+"${args[@]}"} airflow-apiserver airflow db migrate >/dev/null 2>&1
}
# `db reset` isolation fixture: user table with rows, user sequence, exact Celery result tables
# with rows, a moved-prefix table and FAB rows that must be dropped/recreated. `user_fk` is only
# populated in the FK fixture database.
reset_objects_sql() {
  local db="$1"
  psql_file "$db" crates/airflow-db/assets/celery_schema.sql
  psql_db "$db" "
    create table user_keep (id int primary key, v text);
    insert into user_keep values (1, 'keep');
    create sequence user_seq;
    select nextval('user_seq');
    create table _airflow_moved__harness (id int primary key);
    insert into _airflow_moved__harness values (1);
    insert into celery_taskmeta (id, task_id, status) values (1, 'c1', 'SUCCESS');
    insert into celery_tasksetmeta (id, taskset_id) values (1, 'cs1');
    insert into ab_role (id, name) values (1, 'Admin');
    insert into session (id, session_id, expiry) values (1, 'sess', now()::timestamp);
  " >/dev/null
}
reset_state() {
  psql_db "$1" "
    select t.name || '=' || case
      when to_regclass('public.' || t.name) is null then 'absent'
      else (xpath('/row/c/text()', query_to_xml(
        format('select count(*) as c from public.%I', t.name), false, true, '')))[1]::text
    end
    from (values ('user_keep'), ('user_fk'), ('celery_taskmeta'), ('celery_tasksetmeta'),
                 ('_airflow_moved__harness'), ('ab_role'), ('session'), ('connection'),
                 ('alembic_version'), ('alembic_version_fab'), ('slot_pool'), ('log_template'))
         as t(name)
    union all
    select 'user_seq=' || count(*) from pg_sequences
     where schemaname = 'public' and sequencename = 'user_seq'
    order by 1;"
}
non_public_state() {
  psql_db "$1" "
    select 'public.connection=' || coalesce((select string_agg(id || ':' || marker, ',' order by id)
      from public.connection), '<none>');
    select 'public.tables=' || coalesce((select string_agg(tablename, ',' order by tablename)
      from pg_tables where schemaname = 'public'), '<none>');
    select 'alt.connection=' || (to_regclass('alt.connection') is not null)::text;
    select 'alt.tables=' || count(*) from pg_tables where schemaname = 'alt';"
}

# Isolated metadata databases: the corpus never touches the shared `airflow` database. The fresh
# one is initialised by the reference CLI and is the oracle for `db reset` schema parity.
create_isolated "$DB"
create_isolated "$FRESH_DB"
$COMPOSE exec -T -e "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=$ORIG_DSN" \
  airflow-apiserver airflow db migrate >/dev/null 2>&1
$COMPOSE exec -T -e "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=$FRESH_DSN" \
  airflow-apiserver airflow db migrate >/dev/null 2>&1
# Seed FAB roles/views once (the reference init runs `users create` after `db migrate`).
$COMPOSE exec -T -e "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=$ORIG_DSN" airflow-apiserver \
  airflow users create --username cli_bootstrap --firstname CLI --lastname Bootstrap \
  --email cli_bootstrap@example.com --role Admin --password bootstrappw >/dev/null 2>&1

{
  run pools-list pools list
  run pools-get-default pools get default_pool
  run pools-get-missing pools get missing_pool
  run pools-set-new pools set my_pool 5 'My pool'
  run pools-set-update pools set my_pool 9 'Updated pool' --include-deferred
  run pools-get-my pools get my_pool
  run pools-set-negative pools set neg_pool -1 'Infinite'
  run pools-get-negative pools get neg_pool
  cat > "$HOST_TMP/pools.json" <<'JSON'
{
  "imp_a": {"slots": 3, "description": "imported a"},
  "imp_b": {"slots": 7, "description": "", "include_deferred": true},
  "imp_c": {"slots": 2}
}
JSON
  run pools-import-mixed pools import "$ARG_TMP/pools.json"
  run pools-get-imported pools get imp_a
  run pools-export pools export "$ARG_TMP/pools-export.json"
  cat_file "$HOST_TMP/pools-export.json"
  run pools-delete pools delete my_pool
  run pools-delete-missing pools delete missing_pool
  run pools-list-final pools list

  run vars-list-empty variables list
  run vars-list-hide-only variables list --hide-sensitive
  run vars-set-plain variables set my_var hello --description 'A var'
  run vars-get-plain variables get my_var
  run vars-set-json variables set json_var '{"a": 1, "b": [true, null]}'
  run vars-get-raw variables get json_var
  run vars-get-json variables get json_var --json
  run vars-set-quoted variables set quoted_var '"quoted"'
  run vars-get-missing-default variables get missing --default fallback
  run vars-get-missing variables get missing
  run vars-list variables list
  run vars-list-values variables list --show-values
  run vars-list-masked variables list --show-values --hide-sensitive
  run_env vars-list-warning AIRFLOW_VAR_HIDDEN=hidden variables list
  run_env vars-get-env AIRFLOW_VAR_MY_VAR=fromenv variables get my_var
  run vars-export variables export "$ARG_TMP/vars-export.json"
  cat_file "$HOST_TMP/vars-export.json"
  cat > "$HOST_TMP/vars-import.json" <<'JSON'
{
  "imp_str": "hello",
  "imp_obj": {"value": {"x": 2}, "description": "desc"},
  "imp_num": 42,
  "imp_wrap_str": {"value": "plain", "description": ""}
}
JSON
  run vars-import variables import "$ARG_TMP/vars-import.json"
  run vars-get-imp-str variables get imp_str
  run vars-get-imp-obj variables get imp_obj --json
  run vars-get-imp-obj-raw variables get imp_obj
  run vars-get-imp-num variables get imp_num --json
  run vars-import-skip variables import "$ARG_TMP/vars-import.json" -a skip
  run vars-import-fail variables import "$ARG_TMP/vars-import.json" -a fail
  run vars-set-overwrite variables set imp_str changed
  run vars-import-overwrite variables import "$ARG_TMP/vars-import.json"
  run vars-export-after variables export "$ARG_TMP/vars-export2.json"
  cat_file "$HOST_TMP/vars-export2.json"
  printf 'ENV_A=one\n# comment\nENV_B={"x": 1}\n' > "$HOST_TMP/vars.env"
  run vars-import-env variables import "$ARG_TMP/vars.env"
  run vars-get-env-a variables get ENV_A
  run vars-get-env-b variables get ENV_B --json
  run vars-export-stdout variables export -
  run vars-delete variables delete my_var
  run vars-get-deleted variables get my_var
  run vars-list-final variables list

  run conn-list-empty connections list
  run conn-list-hide-only connections list --hide-sensitive
  run conn-add-fields connections add conn_fields --conn-type postgres --conn-host db.example.com --conn-login user --conn-password secret --conn-schema public --conn-port 5432 --conn-description 'Main db'
  run conn-get-fields connections get conn_fields
  run conn-add-uri connections add conn_uri --conn-uri 'http://u:p@host:8080/db?a=1'
  run conn-get-uri connections get conn_uri
  run conn-add-json connections add conn_json --conn-json '{"conn_type":"http","host":"h","login":"l","password":"p","port":9090,"extra":{"key":"value","token":"hidden"}}'
  run conn-get-json connections get conn_json
  run conn-add-extra connections add conn_extra --conn-type postgres --conn-host example.com --conn-extra '{"password":"x","plain":"y"}'
  run conn-get-extra connections get conn_extra
  run conn-add-duplicate connections add conn_extra --conn-type postgres
  run conn-list connections list
  run conn-list-values connections list --show-values
  run conn-list-masked connections list --show-values --hide-sensitive
  run_env conn-list-warning AIRFLOW_CONN_HIDDEN=x connections list
  run_env conn-get-env AIRFLOW_CONN_ENV_CONN='{"conn_type":"http","host":"envhost","login":"eu","password":"ep"}' connections get env_conn
  run_env conn-get-env-json-extra AIRFLOW_CONN_ENV_CONN_EXTRA='{"conn_type":"http","host":"h","extra":"{\"a\":1}"}' connections get env_conn_extra
  run_env conn-get-env-uri-query AIRFLOW_CONN_ENV_CONN_QUERY='http://u:p@h/?a=1' connections get env_conn_query
  run_env conn-get-env-json-uri AIRFLOW_CONN_ENV_CONN_URI='{"uri":"http://u:p@h"}' connections get env_conn_uri
  run_env conn-get-env-json-uri-empty-extra AIRFLOW_CONN_ENV_CONN_URI_EMPTY='{"uri":"http://u:p@h/?__extra__="}' connections get env_conn_uri_empty
  run conn-add-bad-id connections add 'bad id' --conn-type postgres
  run conn-add-missing connections add conn_missing
  run conn-add-both connections add both --conn-type http --conn-uri 'http://h' --conn-json '{}'
  run conn-export-json connections export "$ARG_TMP/conns.json"
  cat_file "$HOST_TMP/conns.json"
  run conn-export-env-uri connections export "$ARG_TMP/conns.env"
  cat_file "$HOST_TMP/conns.env"
  run conn-export-env-json connections export "$ARG_TMP/conns-json.env" --serialization-format json
  cat_file "$HOST_TMP/conns-json.env"
  run conn-export-stdout connections export - --file-format json
  run conn-export-unsupported connections export "$ARG_TMP/conns.txt"
  run conn-export-both-format connections export "$ARG_TMP/x.json" --format env --file-format json
  run conn-export-serialization-error connections export "$ARG_TMP/x.json" --serialization-format json
  cat > "$HOST_TMP/conns-import.json" <<'JSON'
{
  "imp_uri": "postgresql://user:pa%2Fss@host:5432/db?sslmode=require",
  "imp_obj": {"conn_type": "http", "host": "example.com", "login": "u", "password": "p", "port": 8080, "extra": {"a": "b"}},
  "imp_extra_dejson": {"conn_type": "ftp", "host": "f", "extra_dejson": {"x": 1}}
}
JSON
  run conn-import connections import "$ARG_TMP/conns-import.json"
  run conn-get-imp-uri connections get imp_uri
  run conn-get-imp-obj connections get imp_obj
  run conn-get-imp-dejson connections get imp_extra_dejson
  run conn-import-again connections import "$ARG_TMP/conns-import.json"
  run conn-import-overwrite connections import "$ARG_TMP/conns-import.json" --overwrite
  printf 'ENV_CONN=http://eu:ep@envhost:81/path\n' > "$HOST_TMP/conns-import.env"
  run conn-import-env connections import "$ARG_TMP/conns-import.env"
  run conn-get-env-imported connections get env_conn
  run conn-delete connections delete conn_extra
  run conn-delete-missing connections delete conn_extra
  run conn-list-final connections list
  run conn-create-defaults connections create-default-connections
  run conn-create-defaults-again connections create-default-connections
  run conn-get-default-sqlite connections get sqlite_default
  run conn-get-default-ydb connections get ydb_default
  run conn-get-default-azure connections get azure_batch_default
  run conn-get-default-kafka connections get kafka_default

  echo '### db pools'
  psql_q "select pool || '|' || slots || '|' || coalesce(description, '<null>') || '|'
                 || include_deferred || '|' || coalesce(team_name, '<null>')
            from slot_pool order by pool"
  echo '### db variables'
  psql_q "select key || '|' || coalesce(description, '<null>') || '|' || is_encrypted
                 || '|' || coalesce(team_name, '<null>') || '|' || length(val)
            from variable order by key"
  echo '### db connections'
  psql_q "select conn_id || '|' || conn_type || '|' || coalesce(description, '<null>') || '|'
                 || coalesce(host, '<null>') || '|' || coalesce(login, '<null>') || '|'
                 || coalesce(schema, '<null>') || '|' || coalesce(port::text, '<null>') || '|'
                 || is_encrypted || '|' || is_extra_encrypted || '|'
                 || coalesce(team_name, '<null>') || '|' || length(coalesce(password, '')) || '|'
                 || length(coalesce(extra, ''))
            from connection order by conn_id"
} > "$TMP/report"

{
  echo '### users'
  run users-list-bootstrap users list
  run users-list-json-bootstrap users list --output json
  psql_q "insert into ab_user (id, first_name, last_name, username, password, active, email,
                               login_count, fail_login_count, created_on, changed_on)
          values (2, 'Alice', 'Admin', 'alice_probe', 'x', true, 'alice_probe@example.com',
                  0, 0, now(), now()),
                 (3, 'Bob', 'Viewer', 'bob_probe', 'x', true, 'bob_probe@example.com',
                  0, 0, now(), now());
          insert into ab_user_role (id, user_id, role_id)
          values (2, 2, (select id from ab_role where name = 'Admin')),
                 (3, 3, (select id from ab_role where name = 'Viewer'));" >/dev/null
  run users-list users list
  run users-list-json users list --output json
  run users-delete-missing users delete --username ghost
  run users-delete-missing-email users delete --email ghost@example.com
  run users-delete-noargs users delete
  run users-delete-both users delete --username a --email b@example.com
  run users-delete-by-email users delete --email bob_probe@example.com
  run users-delete-by-username users delete --username alice_probe
  run users-delete-again users delete --username alice_probe
  run users-list-final users list
  echo '### users delete creator with user backrefs'
  psql_q "insert into ab_user (id, first_name, last_name, username, password, active, email,
                               login_count, fail_login_count, created_on, changed_on)
          values (10, 'Creator', 'User', 'creator_probe', 'x', true, 'creator_probe@example.com',
                  0, 0, now(), now()),
                 (11, 'Child', 'One', 'child_one', 'x', true, 'child_one@example.com',
                  0, 0, now(), now()),
                 (12, 'Child', 'Two', 'child_two', 'x', true, 'child_two@example.com',
                  0, 0, now(), now());
          update ab_user set created_by_fk = 10, changed_by_fk = 10 where id in (11, 12);" >/dev/null
  run users-delete-creator users delete --username creator_probe
  echo '### db users creator backrefs'
  psql_q "select id || '|' || username || '|' || coalesce(created_by_fk::text, '<null>')
                 || '|' || coalesce(changed_by_fk::text, '<null>')
            from ab_user where id >= 10 order by id"
  echo '### users non-FAB auth manager'
  run_env users-list-simple-auth \
    "AIRFLOW__CORE__AUTH_MANAGER=airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager" \
    users list
  run_env users-delete-simple-auth \
    "AIRFLOW__CORE__AUTH_MANAGER=airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager" \
    users delete --username ghost
  if [ "$MODE" = "--rust" ]; then
    printf '%s\n' 'users list' 'users delete --username ghost' > "$TMP/fallback-non-fab.expected"
    if ! diff -u "$TMP/fallback-non-fab.expected" "$FALLBACK"; then
      echo "non-FAB users commands did not fall back as expected" >&2
      exit 1
    fi
    : > "$FALLBACK"
  fi
  echo '### db users'
  psql_q "select id || '|' || username || '|' || first_name || '|' || last_name || '|' || email
                 || '|' || active
            from ab_user order by id"
  psql_q "select user_id || '|' || role_id from ab_user_role order by id"

  echo '### jobs'
  run jobs-local-empty jobs check --local
  run jobs-local-scheduler jobs check --job-type SchedulerJob --local
  run jobs-hostname-local-conflict jobs check --hostname some-host --local
  run jobs-allow-multiple-limit jobs check --allow-multiple --limit 1
  psql_q "insert into job (state, job_type, start_date, latest_heartbeat, hostname, unixname)
          values ('running', 'SchedulerJob', now(), now(), 'cli-host', 'airflow')" >/dev/null
  run jobs-found-hostname jobs check --hostname cli-host
  run jobs-found-type jobs check --job-type SchedulerJob --hostname cli-host
  run jobs-found-limit-zero jobs check --hostname cli-host --limit 0
  run jobs-wrong-type jobs check --job-type TriggererJob --hostname cli-host
  run jobs-wrong-host jobs check --hostname other-host
  run jobs-alive-list jobs check --job-type SchedulerJob --hostname cli-host --allow-multiple

  echo '### db check'
  run db-check db check --retry 1 --retry-delay 1
  run db-check-migrations db check-migrations -t 5

  echo '### db reset'
  run db-reset db reset --yes
  echo '### db reset schema'
  schema_dump "$DB" > "$TMP/schema-reset.sql"
  schema_dump "$FRESH_DB" > "$TMP/schema-fresh.sql"
  if diff -u "$TMP/schema-fresh.sql" "$TMP/schema-reset.sql"; then
    echo 'schema: matches fresh reference init'
  else
    echo 'schema: differs from fresh reference init' >&2
    exit 1
  fi
  echo '### db reset alembic'
  psql_q "select 'core:' || version_num from alembic_version
          union all select 'fab:' || version_num from alembic_version_fab order by 1"
  echo '### db reset seed'
  seed_state "$DB" > "$TMP/seed-reset.txt"
  seed_state "$FRESH_DB" > "$TMP/seed-fresh.txt"
  cat "$TMP/seed-reset.txt"
  if diff -u "$TMP/seed-fresh.txt" "$TMP/seed-reset.txt"; then
    echo 'seed: matches fresh reference init'
  else
    echo 'seed: differs from fresh reference init' >&2
    exit 1
  fi

  echo '### db reset user objects'
  reset_objects_sql "$DB"
  run db-reset-objects db reset --yes
  echo '### db reset user objects state'
  reset_state "$DB"
  psql_q "
    create table _airflow_moved__harness (id int primary key);
    insert into _airflow_moved__harness values (1);
    insert into ab_role (id, name) values (1, 'Admin');
    insert into session (id, session_id, expiry) values (1, 'sess', now()::timestamp);
  " >/dev/null
  run db-reset-objects-skip db reset --yes --skip-init
  echo '### db reset user objects skip state'
  reset_state "$DB"

  echo '### db reset user fk'
  create_isolated "$FK_DB"
  reference_migrate "$FK_DB"
  reset_objects_sql "$FK_DB"
  psql_db "$FK_DB" "
    insert into connection (id, conn_id, conn_type, is_encrypted, is_extra_encrypted)
    values (1, 'keep_conn', 'http', false, false);
    create table user_fk (id int primary key, conn_id varchar(250) references public.connection(conn_id));
    insert into user_fk values (1, 'keep_conn');
  " >/dev/null
  run_quiet_db db-reset-user-fk "$FK_DB" db reset --yes
  echo '### db reset user fk state'
  reset_state "$FK_DB"
  run_quiet_db db-reset-user-fk-skip "$FK_DB" db reset --yes --skip-init
  echo '### db reset user fk skip state'
  reset_state "$FK_DB"

  echo '### users delete ambiguous username'
  create_isolated "$DUP_DB"
  reference_migrate "$DUP_DB"
  psql_db "$DUP_DB" "
    drop index idx_ab_user_username;
    insert into ab_user (id, first_name, last_name, username, password, active, email,
                         login_count, fail_login_count, created_on, changed_on)
    values (101, 'Bob', 'Upper', 'Bob', 'x', true, 'Bob@example.com', 0, 0, now(), now()),
           (102, 'bob', 'Lower', 'bob', 'x', true, 'bob@example.com', 0, 0, now(), now());
  " >/dev/null
  run_db users-delete-ambiguous-bob "$DUP_DB" users delete --username Bob
  echo '### db users ambiguous state'
  psql_db "$DUP_DB" "select id || '|' || username || '|' || email from ab_user order by id"

  echo '### db reset non-public schema config'
  create_isolated "$SCHEMA_DB"
  psql_db "$SCHEMA_DB" "
    create schema alt;
    create table public.connection (id int primary key, marker text);
    insert into public.connection values (1, 'keep'), (2, 'also_keep');" >/dev/null
  reference_migrate "$SCHEMA_DB" "AIRFLOW__DATABASE__SQL_ALCHEMY_SCHEMA=alt"
  run_db_vars db-reset-schema-config "$SCHEMA_DB" \
    "AIRFLOW__DATABASE__SQL_ALCHEMY_SCHEMA=alt" "" db reset --yes
  echo '### db reset non-public schema config state'
  non_public_state "$SCHEMA_DB"

  echo '### db reset non-public schema search_path'
  create_isolated "$PATH_DB"
  psql_db "$PATH_DB" "
    create schema alt;
    create table public.connection (id int primary key, marker text);
    insert into public.connection values (1, 'keep'), (2, 'also_keep');" >/dev/null
  reference_migrate "$PATH_DB" "" "?options=-csearch_path%3Dalt"
  run_db_vars db-reset-schema-search-path "$PATH_DB" "" \
    "?options=-csearch_path%3Dalt" db reset --yes
  echo '### db reset non-public schema search_path state'
  non_public_state "$PATH_DB"

  if [ "$MODE" = "--rust" ]; then
    printf '%s\n' 'db reset --yes' 'db reset --yes' > "$TMP/fallback-schema.expected"
    if ! diff -u "$TMP/fallback-schema.expected" "$FALLBACK"; then
      echo "non-public schema reset did not fall back as expected" >&2
      exit 1
    fi
    : > "$FALLBACK"
  fi
} >> "$TMP/report"

rm -rf "$HOST_TMP"
if [ "$MODE" = "--rust" ] && [ -s "$FALLBACK" ]; then
  echo "ported commands fell back to the Python CLI:" >&2
  cat "$FALLBACK" >&2
  exit 1
fi
cat "$TMP/report"
