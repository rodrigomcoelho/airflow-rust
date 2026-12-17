#!/usr/bin/env bash
# SimpleAuthManager login: Airflow 3.4.0 and the front door must give the same answers with two
# teams, without teams and with all_admins, and each must accept the other's token. Without teams it
# also compares what each role may read and write.
#
# While `core.multi_team` keeps native data off, the `teams` case reaches the original for every
# answer: its "from the original" count drops to the other cases' number when that gate falls.
#
# Starts its own containers and needs `cargo build -p airflow-api-server` first.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

NET=airflow-simple-auth
PG_PORT="${SIMPLE_AUTH_PG_PORT:-18940}"
REF_PORT="${SIMPLE_AUTH_REF_PORT:-18938}"
RUST_PORT="${SIMPLE_AUTH_RUST_PORT:-18939}"
REF="http://localhost:$REF_PORT"
RUST="http://localhost:$RUST_PORT"
TMP="$(mktemp -d)"
FRONT=""

stop_front() { [ -z "$FRONT" ] || { kill "$FRONT" && wait "$FRONT"; } 2>/dev/null || true; FRONT=""; }
cleanup() {
  stop_front
  docker rm -f "$NET-api" "$NET-pg" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
  rm -rf "$TMP"
}
trap cleanup EXIT

wait_for() {
  for _ in $(seq 1 180); do
    curl -sf -o /dev/null -m 2 "$1/api/v2/version" && return
    sleep 1
  done
  echo "$1 did not become healthy" >&2
  docker logs --tail 20 "$NET-api" >&2 || true
  cat "$TMP/front.log" >&2 || true
  exit 1
}

# Every token is replaced by the claims it carries, without the ones that change on each login.
call() {
  local label="$1"
  shift
  echo "### $label"
  curl -sS -D "$TMP/headers" -o "$TMP/body" -w '%{http_code}\n' "$@"
  python3 - "$TMP/headers" "$TMP/body" <<'PY'
import base64, json, re, sys
def claims(match):
    part = match[0].split(".")[1]
    data = json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))
    for name in ("jti", "exp", "iat", "nbf"):
        data.pop(name, None)
    return json.dumps(data, sort_keys=True)
text = "".join(l for l in open(sys.argv[1]) if l.lower().startswith(("location:", "set-cookie:")))
text += open(sys.argv[2]).read()
print(re.sub(r"expires=[^;]*;", "expires=*;", re.sub(r"ey[\w-]+\.[\w-]+\.[\w-]+", claims, text)))
PY
}

login() {
  curl -sS -H "$JSON" -d "{\"username\":\"$2\",\"password\":\"$3\"}" "$1/auth/token" |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["access_token"])'
}

# `$1` answers; tokens come from `$2`, so each side also checks the other's.
JSON='Content-Type: application/json'
probe() {
  local base="$1" other="$2" user token body
  for body in '{"username":"viewer_a","password":"vpw"}' '{"username":"viewer_a","password":"x"}' \
    '{"username":"nobody","password":"x"}' '{"username":"","password":"x"}' '{"username":"a"}' \
    '{"username":"a","password":"b","c":1}' '{"username":1,"password":"b"}' '[]' '{x'; do
    call "json $body" -H "$JSON" -d "$body" "$base/auth/token"
    call "cli $body" -H "$JSON" -d "$body" "$base/auth/token/cli"
  done
  call "form" -d 'username=viewer_a&password=vpw' "$base/auth/token"
  call "form missing" -d 'username=viewer_a' "$base/auth/token"
  call "cli form" -d 'username=viewer_a&password=vpw' "$base/auth/token/cli"
  call "content type" -H 'Content-Type: text/plain' -d x "$base/auth/token"
  call "all admins token" "$base/auth/token"
  call "all admins login" "$base/auth/token/login"
  call "all admins login next" "$base/auth/token/login?next=/dags"
  call "all admins login unsafe" "$base/auth/token/login?next=//evil.example/"
  call "login redirect" "$base/api/v2/auth/login"
  call "login redirect next" "$base/api/v2/auth/login?next=/dags"
  for user in root:rootpw viewer_a:vpw multi:mpw; do
    token="$(login "$other" "${user%%:*}" "${user##*:}")"
    call "me $user" -H "Authorization: Bearer $token" "$base/ui/auth/me"
    call "ui token $user" -H "Authorization: Bearer $token" -H "$JSON" \
      -d '{"token_type":"cli"}' "$base/ui/auth/token"
  done
  call "logout" -H "Authorization: Bearer $token" "$base/api/v2/auth/logout"
}

# What one caller may do: whole answers for reads, the status for writes (each undoes itself) and for
# the reads whose body changes between two calls.
JSON_OUT='%{http_code}\n'
role_probe() {
  local base="$1" who="$2" dag=ui_parity_healthy path entry
  shift 2
  for path in dags "dags/$dag" "dags/$dag/dagVersions" \
    "dags/$dag/dagRuns" "dags/$dag/dagRuns/seed" "dags/$dag/dagRuns/seed/taskInstances" \
    "dags/$dag/dagRuns/seed/taskInstances/extract" "dags/$dag/dagRuns/seed/hitlDetails" \
    "dags/$dag/dagRuns/seed/taskInstances/extract/xcomEntries" "dagSources/$dag" dags/missing \
    "dags/$dag/dagRuns/seed/upstreamAssetEvents" dagStats "dagStats?dag_ids=$dag" dagTags dagBundles \
    dagWarnings variables variables/seed connections connections/seed pools pools/seed assets \
    assets/aliases assets/events "backfills?dag_id=$dag" importErrors jobs; do
    echo "### $who GET $path"
    curl -sS -w "\n$JSON_OUT" "$@" "$base/api/v2/$path"
  done
  while IFS='|' read -r entry path body; do
    echo "### $who $entry $path"
    curl -sS -o "$TMP/body" -w "$JSON_OUT" "$@" -X "$entry" -H "$JSON" ${body:+-d "$body"} "$base/api/v2/$path"
    grep -h Forbidden "$TMP/body" || true
    [[ "$path" != *dagRuns ]] || grep -o '"triggering_user_name":[^,]*' "$TMP/body" || true
  done <<WRITES
GET|dags/$dag/details|
GET|dags/$dag/tasks|
GET|eventLogs|
GET|eventLogs/1|
PATCH|dags/$dag|{"is_paused":false}
POST|dags/$dag/favorite|
POST|dags/$dag/unfavorite|
POST|dags/$dag/dagRuns|{"dag_run_id":"ab","logical_date":null}
PATCH|dags/$dag/dagRuns/ab|{"note":"n"}
DELETE|dags/$dag/dagRuns/ab|
POST|pools|{"name":"ab","slots":1}
PATCH|pools/ab|{"name":"ab","slots":2}
DELETE|pools/ab|
POST|variables|{"key":"ab","value":"1"}
PATCH|variables/ab|{"key":"ab","value":"2"}
DELETE|variables/ab|
POST|connections|{"connection_id":"ab","conn_type":"http"}
PATCH|connections/ab|{"connection_id":"ab","conn_type":"http"}
DELETE|connections/ab|
POST|backfills|{"dag_id":"missing","from_date":"2026-01-01T00:00:00Z","to_date":"2026-01-02T00:00:00Z"}
WRITES
}

roles() {
  local base="$1" other="$2" user
  for user in root:rootpw opal:opw 1:upw viewer_a:vpw; do
    role_probe "$base" "${user%%:*}" -H "Authorization: Bearer $(login "$other" "${user%%:*}" "${user##*:}")"
  done
}

# Under all_admins a request without a header is the admin's, whatever its cookie says.
anonymous() {
  role_probe "$1" anonymous
  role_probe "$1" "bad cookie" -H 'Cookie: _token=x'
  echo "### bad token"
  curl -sS -o /dev/null -w '%{http_code}\n' -H 'Authorization: Bearer x' "$1/api/v2/pools" | sed 's/40[13]/refused/'
}

compare() {
  local name="$1" probe="$2"
  : > "$TMP/fallback"
  "$probe" "$REF" "$RUST" > "$TMP/$name.ref"
  "$probe" "$RUST" "$REF" > "$TMP/$name.rust"
  diff "$TMP/$name.ref" "$TMP/$name.rust"
  echo "$name: $(grep -c '^###' "$TMP/$name.ref") answers identical," \
    "$(grep -vc /api/v2/version "$TMP/fallback" || true) from the original"
}

seed() {
  local token path body
  docker exec "$NET-api" airflow dags reserialize >/dev/null
  token="$(login "$REF" root rootpw)"
  curl -sSf -o /dev/null -X PATCH -H "Authorization: Bearer $token" -H "$JSON" \
    -d '{"is_paused":false}' "$REF/api/v2/dags/ui_parity_healthy"
  while IFS='|' read -r path body; do
    curl -sSf -o /dev/null -H "Authorization: Bearer $token" -H "$JSON" -d "$body" "$REF/api/v2/$path"
  done <<'SEED'
dags/ui_parity_healthy/dagRuns|{"dag_run_id":"seed","logical_date":null}
pools|{"name":"seed","slots":3}
variables|{"key":"seed","value":"1"}
connections|{"connection_id":"seed","conn_type":"http"}
SEED
}

# The seeded pool and every Dag belong to team_b.
make_teams() {
  docker exec "$NET-api" bash -c 'airflow teams create team_a; airflow teams create team_b' >/dev/null
  docker exec "$NET-pg" psql -U airflow -q -v ON_ERROR_STOP=1 -c \
    "update slot_pool set team_name = 'team_b' where pool = 'seed';
     insert into dag_bundle_team select name, 'team_b' from dag_bundle" >/dev/null
}

run_case() {
  local name="$1" entry
  shift
  local env_args=()
  local settings=(
    "AIRFLOW__CORE__AUTH_MANAGER=airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
    "AIRFLOW__API__SECRET_KEY=simple-auth-harness"
    "AIRFLOW__CORE__FERNET_KEY=MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE="
    "AIRFLOW__API_AUTH__JWT_SECRET=simple-auth-harness-secret-simple-auth-harness-secret-simple-auth"
    "$@"
  )
  for entry in "${settings[@]}"; do env_args+=(-e "$entry"); done
  stop_front
  docker rm -f "$NET-api" >/dev/null 2>&1 || true
  docker run -d --name "$NET-api" --network "$NET" -p "127.0.0.1:$REF_PORT:8080" "${env_args[@]}" \
    -v "$PWD/harness/ui-parity/fixtures/dags:/opt/airflow/dags:ro" \
    -e PASSWORDS="$PASSWORDS" -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
    -e AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE=/tmp/passwords.json \
    -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@$NET-pg/airflow" \
    --entrypoint bash "${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.0}" -c \
    'echo "$PASSWORDS" > /tmp/passwords.json; airflow db migrate; exec airflow api-server --workers 1' >/dev/null
  wait_for "$REF"
  env "${settings[@]}" PORT="$RUST_PORT" \
    AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE="$TMP/passwords.json" \
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@localhost:$PG_PORT/airflow" \
    RUST_FALLBACK_LOG="$TMP/fallback" \
    RUST_ORIGINAL_COMMAND="python3 scripts/port-forward.py {port} 127.0.0.1 $REF_PORT" \
    target/debug/run-original-stack > "$TMP/front.log" 2>&1 &
  FRONT=$!
  wait_for "$RUST"
  compare "$name" probe
}

PASSWORDS='{"root":"rootpw","viewer_a":"vpw","multi":"mpw","opal":"opw","1":"upw"}'
echo "$PASSWORDS" > "$TMP/passwords.json"
docker network create "$NET" >/dev/null
docker run -d --name "$NET-pg" --network "$NET" -p "127.0.0.1:$PG_PORT:5432" \
  -e POSTGRES_USER=airflow -e POSTGRES_PASSWORD=airflow -e POSTGRES_DB=airflow postgres:16 >/dev/null
until docker exec "$NET-pg" pg_isready -h 127.0.0.1 -U airflow >/dev/null 2>&1; do sleep 1; done

USERS=AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS
run_case no-teams "$USERS=root:admin,viewer_a:viewer,multi:op,opal:op,1:user"
seed
compare roles roles
make_teams
compare roles-with-teams roles
run_case teams AIRFLOW__CORE__MULTI_TEAM=True "$USERS=root:admin,viewer_a:viewer:team_a,multi:op:team_b|team_a|ghost"
run_case all-admins AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=True "$USERS=root:admin,viewer_a:viewer,multi:op"
compare all-admins-api anonymous
