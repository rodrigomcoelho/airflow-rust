#!/usr/bin/env bash
# SimpleAuthManager login: Airflow 3.4.0 and the front door must give the same answers with two
# teams, without teams and with all_admins, and each must accept the other's token.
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

run_case() {
  local name="$1" entry
  shift
  local env_args=()
  local settings=(
    "AIRFLOW__CORE__AUTH_MANAGER=airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
    "AIRFLOW__API_AUTH__JWT_SECRET=simple-auth-harness-secret-simple-auth-harness-secret-simple-auth"
    "$@"
  )
  for entry in "${settings[@]}"; do env_args+=(-e "$entry"); done
  stop_front
  docker rm -f "$NET-api" >/dev/null 2>&1 || true
  docker run -d --name "$NET-api" --network "$NET" -p "127.0.0.1:$REF_PORT:8080" "${env_args[@]}" \
    -e PASSWORDS="$PASSWORDS" -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
    -e AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE=/tmp/passwords.json \
    -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@$NET-pg/airflow" \
    --entrypoint bash "${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.0}" -c \
    'echo "$PASSWORDS" > /tmp/passwords.json; airflow db migrate; airflow teams create team_a;
     airflow teams create team_b; exec airflow api-server --workers 1' >/dev/null
  wait_for "$REF"
  env "${settings[@]}" PORT="$RUST_PORT" \
    AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE="$TMP/passwords.json" \
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@localhost:$PG_PORT/airflow" \
    RUST_FALLBACK_LOG="$TMP/$name.fallback" \
    RUST_ORIGINAL_COMMAND="python3 scripts/port-forward.py {port} 127.0.0.1 $REF_PORT" \
    target/debug/run-original-stack > "$TMP/front.log" 2>&1 &
  FRONT=$!
  wait_for "$RUST"
  probe "$REF" "$RUST" > "$TMP/$name.ref"
  probe "$RUST" "$REF" > "$TMP/$name.rust"
  diff "$TMP/$name.ref" "$TMP/$name.rust"
  echo "$name: $(grep -c '^###' "$TMP/$name.ref") answers identical," \
    "$(grep -vc /api/v2/version "$TMP/$name.fallback" || true) from the original"
}

PASSWORDS='{"root":"rootpw","viewer_a":"vpw","multi":"mpw"}'
echo "$PASSWORDS" > "$TMP/passwords.json"
docker network create "$NET" >/dev/null
docker run -d --name "$NET-pg" --network "$NET" -p "127.0.0.1:$PG_PORT:5432" \
  -e POSTGRES_USER=airflow -e POSTGRES_PASSWORD=airflow -e POSTGRES_DB=airflow postgres:16 >/dev/null
until docker exec "$NET-pg" pg_isready -h 127.0.0.1 -U airflow >/dev/null 2>&1; do sleep 1; done

USERS=AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS
run_case teams AIRFLOW__CORE__MULTI_TEAM=True "$USERS=root:admin,viewer_a:viewer:team_a,multi:op:team_b|team_a|ghost"
run_case no-teams "$USERS=root:admin,viewer_a:viewer,multi:op"
run_case all-admins AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=True "$USERS=root:admin,viewer_a:viewer,multi:op"
