#!/usr/bin/env bash
# SimpleAuthManager login: Airflow 3.4.1 and the front door must give the same answers with two
# teams, without teams and with all_admins, and each must accept the other's token. Without teams it
# also compares what each role may read and write and what the Rust UI's server functions answer
# for each role; under all_admins it checks the anonymous admin's answers too.
#
# The `teams` case also compares the team-scoped native Dags reads; the rest of the data routes
# still reach the original while `core.multi_team` keeps them off.
#
# Starts its own containers and needs `cargo build -p airflow-api-server` first.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

NET="${SIMPLE_AUTH_NET:-airflow-simple-auth}"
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

# The login page and its files: status, headers and a digest of the decoded body. A compressed
# answer's length is not compared: the reference streams it in chunks.
page() {
  local label="$1"
  shift
  echo "### page $label"
  : > "$TMP/body"
  curl -sS --compressed -D "$TMP/headers" -o "$TMP/body" -w '%{http_code}\n' "$@"
  python3 - "$TMP/headers" "$TMP/body" <<'PY'
import hashlib, sys
keep = ("content-type", "content-length", "content-encoding", "accept-ranges", "etag",
        "last-modified", "vary", "allow", "cache-control")
pairs = (line.split(":", 1) for line in open(sys.argv[1]) if ":" in line)
headers = {name.lower(): value.strip() for name, value in pairs}
if "content-encoding" in headers:
    headers.pop("content-length", None)
for name in keep:
    if name in headers:
        print(f"{name}: {headers[name]}")
body = open(sys.argv[2], "rb").read()
# `curl -I` writes the headers, date and server included, where the body goes.
print(hashlib.md5(b"" if body.startswith(b"HTTP/") else body).hexdigest())
PY
}

pages() {
  local base="$1" path file
  for path in /auth/ /auth/login /auth/login/ "/auth/login?next=/dags" /auth/nowhere \
    /auth/static/nope; do
    page "GET $path" "$base$path"
  done
  page "POST /auth/login" -X POST "$base/auth/login"
  for file in assets/index-Cuh_ZP3x.js pin_32.png pin_100.png; do
    path="$base/auth/static/$file"
    page "GET $file" "$path"
    page "GET gzip $file" -H 'Accept-Encoding: gzip' "$path"
    page "HEAD $file" -I "$path"
    # The image's own date and tag: they differ between the amd64 and arm64 images.
    curl -sS -o /dev/null -D "$TMP/seen" "$REF/auth/static/$file"
    page "not modified since $file" \
      -H "If-Modified-Since: $(sed -n 's/^last-modified: *//Ip' "$TMP/seen" | tr -d '\r')" "$path"
    page "tag $file" -H "If-None-Match: $(sed -n 's/^etag: *//Ip' "$TMP/seen" | tr -d '\r')" "$path"
    page "stale tag $file" -H 'If-None-Match: "x"' "$path"
  done
  page "range" -H 'Range: bytes=0-9' "$base/auth/static/pin_32.png"
}

login() {
  curl -sS -H "$JSON" -d "{\"username\":\"$2\",\"password\":\"$3\"}" "$1/auth/token" |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["access_token"])'
}

# `$1` answers; tokens come from `$2`, so each side also checks the other's.
JSON='Content-Type: application/json'

# answer <out> <base> <token|-> <method> <path> [body] [curl header...]: status, body in <out>.
answer() {
  local out="$1" base="$2" token="$3" method="$4" path="$5" body="${6:-}"
  shift 6 || true
  local args=(-sS -o "$out" -w '%{http_code}' -X "$method")
  [ "$token" = - ] || args+=(-H "Authorization: Bearer $token")
  [ -n "$body" ] && args+=(-H "$JSON" -d "$body")
  curl "${args[@]}" "$@" "$base$path"
}

probe() {
  local base="$1" other="$2" user token body hostport
  hostport="${base#http://}"
  pages "$base"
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
  call "all admins login triple slash" \
    "$base/auth/token/login?next=https%3A%2F%2F%2F$hostport%2Fdags"
  call "login redirect" "$base/api/v2/auth/login"
  call "login redirect next" "$base/api/v2/auth/login?next=/dags"
  call "login redirect empty next" "$base/api/v2/auth/login?next="
  call "login redirect backslash path" "$base/api/v2/auth/login?next=%5Cdags"
  call "login redirect triple slash" \
    "$base/api/v2/auth/login?next=https%3A%2F%2F%2F$hostport%2Fdags"
  call "login redirect single slash" \
    "$base/api/v2/auth/login?next=https%3A%2F$hostport%2Fdags"
  call "login redirect encoded authority" \
    "$base/api/v2/auth/login?next=https%3A%2F%2F$hostport%255C%40evil.example%2F"
  call "login redirect backslash host" \
    "$base/api/v2/auth/login?next=https%3A%2F%2F$hostport%5C%2Fevil.example%2F"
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
     insert into dag_bundle_team select name, 'team_b' from dag_bundle;
     insert into backfill (id, dag_id, from_date, to_date, dag_run_conf, is_paused, reprocess_behavior,
                           max_active_runs, created_at, completed_at, updated_at, triggering_user_name)
     values
       (981001, 'ui_parity_healthy', '2026-01-14 00:00:00+00', '2026-01-14 12:00:00+00', '{}', false,
        'none', 1, '2026-01-15 11:00:00+00', null, '2026-01-15 11:00:00+00', 'airflow'),
       (981002, 'ui_parity_failed', '2026-01-13 00:00:00+00', '2026-01-13 06:00:00+00', '{}', false,
        'failed', 2, '2026-01-15 09:58:00+00', null, '2026-01-15 09:58:00+00', 'airflow')
     on conflict (id) do nothing;
     insert into backfill_dag_run (id, backfill_id, dag_run_id, sort_ordinal, exception_reason, logical_date, partition_key)
     values
       (986001, 981001, null, 1, 'in flight', '2026-01-14 00:00:00+00', null)
     on conflict (id) do nothing;
     select setval('backfill_id_seq', greatest(981002, nextval('backfill_id_seq')), true);
     select setval('backfill_dag_run_id_seq', greatest(986001, nextval('backfill_dag_run_id_seq')), true);" >/dev/null
  # 3.4.1 caches the team of a Dag for 30 s; restart the reference so its next decision sees
  # the rows created above instead of the pre-team None.
  docker restart "$NET-api" >/dev/null
  wait_for "$REF"
}

run_case() {
  local name="$1" entry
  shift
  local env_args=()
  settings=(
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
    --entrypoint bash "${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.1}" -c \
    'echo "$PASSWORDS" > /tmp/passwords.json; airflow db migrate; exec airflow api-server --workers 1' >/dev/null
  wait_for "$REF"
  start_front
  compare "$name" probe
}

# start_front [setting...]: the front door with the case's settings plus these.
start_front() {
  stop_front
  env AIRFLOW__RUST_UI__MODE=react "${settings[@]}" "$@" PORT="$RUST_PORT" \
    AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE="$TMP/passwords.json" \
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@localhost:$PG_PORT/airflow" \
    RUST_FALLBACK_LOG="$TMP/fallback" \
    RUST_ORIGINAL_COMMAND="python3 scripts/port-forward.py {port} 127.0.0.1 $REF_PORT" \
    target/debug/run-original-stack > "$TMP/front.log" 2>&1 &
  FRONT=$!
  wait_for "$RUST"
}

# The Rust UI's server functions must refuse and allow what 3.4.1's routes do for each role, list
# the same rows and return the same shell and token claims. Only the status is compared for most:
# the two answer with different shapes.
ui_roles() {
  local user token ui ref um up ub rm rp rb want got failed=0 checked=0
  start_front AIRFLOW__RUST_UI__MODE=rust
  for user in root:rootpw opal:opw 1:upw viewer_a:vpw; do
    token="$(login "$REF" "${user%%:*}" "${user##*:}")"
    while IFS='|' read -r ui ref; do
      read -r um up ub <<< "$ui"
      read -r rm rp rb <<< "$ref"
      want="$(answer "$TMP/want" "$REF" "$token" "$rm" "$rp" "$rb")"
      got="$(answer "$TMP/got" "$RUST" "$token" "$um" "$up" "$ub")"
      checked=$((checked + 1))
      if [ "$want" != "$got" ]; then
        echo "${user%%:*} $um $up: want $want ($rm $rp) got $got $(head -c 150 "$TMP/got")"
        failed=$((failed + 1))
      elif [ "$up" = "/ui/api/dags?query=" ] && [ "$want" = 200 ] &&
        [ "$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["total_entries"])' "$TMP/want")" != \
          "$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["total_entries"])' "$TMP/got")" ]; then
        echo "${user%%:*} $um $up: the lists differ"
        failed=$((failed + 1))
      fi
    done <<'PAIRS'
GET /ui/api/dags?query=|GET /ui/dags
GET /ui/api/dags/folders|GET /ui/dags/folders
GET /ui/api/detail/dag/ui_parity_healthy/tasks|GET /api/v2/dags/ui_parity_healthy/tasks
GET /ui/api/config|GET /ui/config
GET /ui/api/dashboard/dag_stats|GET /ui/dashboard/dag_stats
GET /ui/api/connections?query=|GET /api/v2/connections
GET /ui/api/pools?query=|GET /api/v2/pools
GET /ui/api/variables?query=|GET /api/v2/variables
GET /ui/api/events?query=|GET /api/v2/eventLogs
GET /ui/api/admin/jobs?query=|GET /api/v2/jobs
GET /ui/api/admin/configs|GET /api/v2/config
GET /ui/api/assets?query=|GET /api/v2/assets
GET /ui/api/backfills?query=|GET /ui/backfills
GET /ui/api/dag_bundles?query=|GET /api/v2/dagBundles
GET /ui/api/dag_runs?query=|GET /api/v2/dags/~/dagRuns
GET /ui/api/task_instances?query=|GET /api/v2/dags/~/dagRuns/~/taskInstances
GET /ui/api/grid/ti_summaries/ui_parity_healthy?run_ids=seed|GET /ui/grid/ti_summaries/ui_parity_healthy?run_ids=seed
PATCH /ui/api/dags?dag_id=missing {"body":{"is_paused":false}}|PATCH /api/v2/dags/missing {"is_paused":false}
POST /ui/api/dags/dag_runs?dag_id=missing {"body":{}}|POST /api/v2/dags/missing/dagRuns {}
POST /ui/api/backfills {"body":{"dag_id":"missing","from_date":"2026-01-01T00:00:00Z","to_date":"2026-01-02T00:00:00Z"}}|POST /api/v2/backfills {"dag_id":"missing","from_date":"2026-01-01T00:00:00Z","to_date":"2026-01-02T00:00:00Z"}
PUT /ui/api/backfills/999999/pause|PUT /api/v2/backfills/999999/pause
POST /ui/api/dag_runs/patch {"request":{"dag_id":"missing","dag_run_id":"x","note":"n"}}|PATCH /api/v2/dags/missing/dagRuns/x {"note":"n"}
POST /ui/api/assets/materialize?asset_id=999999 {}|POST /api/v2/assets/999999/materialize {}
PATCH /ui/api/pools?pool_name=missing {"body":{"name":"missing","slots":1}}|PATCH /api/v2/pools/missing {"name":"missing","slots":1}
PATCH /ui/api/variables?variable_key=missing {"body":{"key":"missing","value":"1"}}|PATCH /api/v2/variables/missing {"key":"missing","value":"1"}
DELETE /ui/api/pools?pool_name=missing|DELETE /api/v2/pools/missing
DELETE /ui/api/variables?variable_key=missing|DELETE /api/v2/variables/missing
PAIRS
    curl -sS "$REF/ui/auth/menus" -H "Authorization: Bearer $token" -o "$TMP/menus"
    curl -sS "$REF/ui/auth/me" -H "Authorization: Bearer $token" -o "$TMP/me"
    curl -sS "$RUST/ui/api/shell" -H "Authorization: Bearer $token" -o "$TMP/shell"
    checked=$((checked + 1))
    if ! python3 - "$TMP/shell" "$TMP/menus" "$TMP/me" <<'PY'
import json, sys
shell, menus, me = (json.load(open(path)) for path in sys.argv[1:])
want = {
    "authorized_menu_items": menus["authorized_menu_items"],
    "extra_menu_items": menus["extra_menu_items"],
    "current_user": {
        "id": me["id"],
        "username": me["username"],
        "display_name": me["display_name"],
        "teams": me["teams"],
    },
}
got = {key: shell.get(key) for key in want}
if got != want:
    print(f"shell differs: want {want}, got {got}")
    sys.exit(1)
PY
    then
      echo "${user%%:*}: the shell differs"
      failed=$((failed + 1))
    fi
    want="$(curl -sS -o "$TMP/ref-token" -w '%{http_code}' -X POST -H "Authorization: Bearer $token" \
      -H "$JSON" -d '{"token_type":"cli"}' "$REF/ui/auth/token")"
    got="$(curl -sS -o "$TMP/ui-token" -w '%{http_code}' -X POST -H "Authorization: Bearer $token" \
      -H "$JSON" -d '{"token_type":"cli"}' "$RUST/ui/api/auth/token")"
    checked=$((checked + 1))
    if [ "$want" != "$got" ]; then
      echo "${user%%:*} token: want $want got $got $(head -c 150 "$TMP/ui-token")"
      failed=$((failed + 1))
    elif [ "$(claims_of "$TMP/ref-token")" != "$(claims_of "$TMP/ui-token")" ]; then
      echo "${user%%:*} token claims differ: want $(claims_of "$TMP/ref-token") got $(claims_of "$TMP/ui-token")"
      failed=$((failed + 1))
    fi
  done
  echo "ui-roles: $((checked - failed)) of $checked server function answers as 3.4.1's"
  start_front
  [ "$failed" = 0 ]
}

# The claims carried by a token body, without the ones that change on each login.
claims_of() {
  python3 - "$1" <<'PY'
import base64, json, sys
data = json.load(open(sys.argv[1]))
part = data["access_token"].split(".")[1]
claims = json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))
for name in ("jti", "exp", "iat", "nbf"):
    claims.pop(name, None)
print(json.dumps(claims, sort_keys=True))
PY
}

# Under all_admins a request without an Authorization header is the anonymous admin's, whatever
# its cookie says, so its server functions must answer like the reference routes.
ui_anonymous() {
  local cookie ui ref um up ub rm rp rb want got failed=0 checked=0
  start_front AIRFLOW__RUST_UI__MODE=rust
  for cookie in - 'Cookie: _token=x'; do
    local extra=()
    [ "$cookie" = - ] || extra=(-H "$cookie")
    while IFS='|' read -r ui ref; do
      read -r um up ub <<< "$ui"
      read -r rm rp rb <<< "$ref"
      want="$(answer "$TMP/want" "$REF" - "$rm" "$rp" "$rb")"
      got="$(answer "$TMP/got" "$RUST" - "$um" "$up" "$ub" ${extra[@]+"${extra[@]}"})"
      checked=$((checked + 1))
      if [ "$want" != "$got" ]; then
        echo "anonymous $cookie: $um $up want $want ($rm $rp) got $got $(head -c 150 "$TMP/got")"
        failed=$((failed + 1))
      fi
    done <<'PAIRS'
GET /ui/api/dags?query=|GET /ui/dags
GET /ui/api/config|GET /ui/config
GET /ui/api/connections?query=|GET /api/v2/connections
DELETE /ui/api/pools?pool_name=missing|DELETE /api/v2/pools/missing
PATCH /ui/api/pools?pool_name=missing {"body":{"name":"missing","slots":1}}|PATCH /api/v2/pools/missing {"name":"missing","slots":1}
PAIRS
  done
  curl -sS "$REF/ui/auth/menus" -o "$TMP/menus"
  curl -sS "$REF/ui/auth/me" -o "$TMP/me"
  curl -sS "$RUST/ui/api/shell" -o "$TMP/shell"
  checked=$((checked + 1))
  if ! python3 - "$TMP/shell" "$TMP/menus" "$TMP/me" <<'PY'
import json, sys
shell, menus, me = (json.load(open(path)) for path in sys.argv[1:])
want = {
    "authorized_menu_items": menus["authorized_menu_items"],
    "extra_menu_items": menus["extra_menu_items"],
    "current_user": {
        "id": me["id"],
        "username": me["username"],
        "display_name": me["display_name"],
        "teams": me["teams"],
    },
}
got = {key: shell.get(key) for key in want}
if got != want:
    print(f"shell differs: want {want}, got {got}")
    sys.exit(1)
PY
  then
    echo "anonymous: the shell differs"
    failed=$((failed + 1))
  fi
  echo "ui-anonymous: $((checked - failed)) of $checked server function answers as 3.4.1's"
  start_front
  [ "$failed" = 0 ]
}

# Team-scoped Dag reads: admin, team_b member and team_a member must get the same statuses and
# rows as 3.4.1 from the native allowlisted routes.
teams_reads() {
  local base="$1" other="$2" user token path status
  for user in root:rootpw viewer_a:vpw multi:mpw; do
    token="$(login "$other" "${user%%:*}" "${user##*:}")"
    while read -r path; do
      printf '### %s GET %s\n' "${user%%:*}" "$path"
      status="$(curl -sS -o "$TMP/body" -w '%{http_code}' -H "Authorization: Bearer $token" "$base$path")"
      echo "$status"
      python3 - "$status" "$TMP/body" <<'PY'
import json, sys
status, path = int(sys.argv[1]), sys.argv[2]
if status != 200:
    print("status", status)
    raise SystemExit
data = json.load(open(path))
if "dags" in data:
    print("dags", data.get("total_entries"), sorted(dag["dag_id"] for dag in data["dags"]))
elif "dag_versions" in data:
    print("versions", data.get("total_entries"), sorted(v["version_number"] for v in data["dag_versions"]))
elif "dag_warnings" in data:
    print("warnings", data.get("total_entries"))
elif "tags" in data:
    print("tags", data.get("total_entries"), data.get("tags"))
elif "tasks" in data:
    print("tasks", data.get("total_entries"), sorted(t.get("task_id") for t in data["tasks"]))
elif "dag_runs" in data:
    print("dag_runs", data.get("total_entries"), sorted((row.get("dag_id"), row.get("dag_run_id"), row.get("state"), row.get("team_name")) for row in data["dag_runs"]))
elif "task_instances" in data:
    print("task_instances", data.get("total_entries"), sorted((row.get("dag_id"), row.get("dag_run_id"), row.get("task_id"), row.get("team_name")) for row in data["task_instances"]))
elif "backfills" in data:
    print("backfills", data.get("total_entries"), sorted((row.get("id"), row.get("dag_id"), row.get("dag_display_name")) for row in data["backfills"]))
elif "backfill_dag_runs" in data:
    print("backfill_dag_runs", data.get("total_entries"), sorted((row.get("id"), row.get("backfill_id"), row.get("dag_id"), row.get("sort_ordinal")) for row in data["backfill_dag_runs"]))
elif "dag_run_id" in data and "dag_id" in data:
    print("dag_run", data.get("dag_id"), data.get("dag_run_id"), data.get("state"), data.get("team_name"))
elif "try_number" in data and "task_id" in data and "dag_id" in data:
    print("task_instance", data.get("dag_id"), data.get("dag_run_id"), data.get("task_id"), data.get("try_number"), data.get("team_name"))
elif "from_date" in data and "id" in data and "dag_id" in data:
    print("backfill", data.get("id"), data.get("dag_id"), data.get("is_paused"))
elif "dag_id" in data and "team_name" in data:
    print("details", data.get("dag_id"), data.get("team_name"), (data.get("latest_dag_version") or {}).get("version_number"))
elif "dag_id" in data and "file_token" in data:
    print("dag", data.get("dag_id"))
elif "content" in data and "dag_id" in data:
    print("source", data.get("dag_id"), data.get("language"), len(data.get("content") or ""))
else:
    print("keys", sorted(data))
PY
    done <<'PATHS'
/api/v2/dags
/api/v2/dagTags
/api/v2/dagWarnings
/api/v2/dags/ui_parity_healthy
/api/v2/dags/ui_parity_healthy/details
/api/v2/dags/ui_parity_healthy/tasks
/api/v2/dags/ui_parity_healthy/dagVersions
/api/v2/dags/~/dagVersions
/api/v2/dagSources/ui_parity_healthy
/api/v2/dags/missing
/api/v2/dags/missing/details
/api/v2/dags/~/dagRuns
/api/v2/dags/~/dagRuns?teams=team_b
/api/v2/dags/~/dagRuns?teams=team_a
/api/v2/dags/ui_parity_healthy/dagRuns
/api/v2/dags/ui_parity_healthy/dagRuns/seed
/api/v2/dags/ui_parity_healthy/dagRuns/missing
/api/v2/dags/ui_parity_failed/dagRuns
/api/v2/dags/missing/dagRuns
/api/v2/dags/~/dagRuns/~/taskInstances
/api/v2/dags/~/dagRuns/~/taskInstances?teams=team_b
/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances
/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract
/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/tries
/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/tries/1
/api/v2/dags/missing/dagRuns/~/taskInstances
/api/v2/dags/~/dagRuns/missing/taskInstances
/api/v2/backfills?dag_id=ui_parity_healthy
/api/v2/backfills?dag_id=ui_parity_failed
/api/v2/backfills?dag_id=missing
/api/v2/backfills/981001
/api/v2/backfills/981001/dag_runs
/api/v2/backfills/981002
/api/v2/backfills/981999
PATHS
  done
}

# The native `/ui/api` Dag server functions in multi-team mode must answer the same statuses and
# rows as 3.4.1 for an admin, a team_a viewer with no readable Dag and a multi-team op.
teams_ui_reads() {
  local user token ui ref want got fallback_start failed=0 checked=0
  start_front AIRFLOW__RUST_UI__MODE=rust
  fallback_start="$(wc -l < "$TMP/fallback" 2>/dev/null || echo 0)"
  for user in root:rootpw viewer_a:vpw multi:mpw; do
    token="$(login "$REF" "${user%%:*}" "${user##*:}")"
    while IFS='|' read -r ui ref; do
      want="$(curl -sS -o "$TMP/want" -w '%{http_code}' -H "Authorization: Bearer $token" "$REF$ref")"
      got="$(curl -sS -o "$TMP/got" -w '%{http_code}' -H "Authorization: Bearer $token" "$RUST$ui")"
      checked=$((checked + 1))
      if ! python3 - "$want" "$TMP/want" "$got" "$TMP/got" "$ui" <<'PY'
import json, sys
want, rp, got, gp, ui = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5]
if want != got:
    print(f"status want {want} got {got}", file=sys.stderr)
    sys.exit(1)
if want != "200":
    sys.exit(0)
def load(path):
    text = open(path, "rb").read().decode(errors="replace")
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return [json.loads(line) for line in text.splitlines() if line.strip()]
def norm(value):
    if isinstance(value, list):
        items = [norm(item) for item in value]
        # `detail/grid_summaries` buffers the NDJSON stream's runs as one JSON array.
        if len(items) == 1 and isinstance(items[0], tuple) and items[0][0] == "ti_summaries":
            return items[0]
        return items
    if not isinstance(value, dict):
        return value
    if "dags" in value:
        rows = value.get("dags") or []
        if rows and ("state_counts" in rows[0] or "recent_task_instance_state_counts" in rows[0]):
            return ("counts", sorted((row.get("dag_id"), row.get("state_counts") or row.get("recent_task_instance_state_counts")) for row in rows))
        return ("dags", value.get("total_entries"), sorted((row.get("dag_id"), row.get("team_name")) for row in rows))
    if "dag_versions" in value:
        return ("versions", value.get("total_entries"), sorted((row.get("version_number"), row.get("bundle_version")) for row in value.get("dag_versions", [])))
    if "tasks" in value:
        return ("tasks", value.get("total_entries"), sorted(row.get("task_id") for row in value.get("tasks", [])))
    if "task_instances" in value and "dag_id" in value:
        return ("ti_summaries", value.get("run_id"), value.get("dag_id"), sorted((row.get("task_id"), row.get("state")) for row in value.get("task_instances", [])))
    if "task_id" in value:
        return ("task", value.get("task_id"))
    if "dag_id" in value and "team_name" in value:
        return ("details", value.get("dag_id"), value.get("team_name"), (value.get("latest_dag_version") or {}).get("version_number"))
    if "content" in value and "dag_id" in value:
        return ("source", value.get("dag_id"), value.get("language"), len(value.get("content") or ""))
    if "folders" in value:
        return ("folders", value.get("total_entries"), sorted((row.get("bundle_name"), row.get("folder")) for row in value.get("folders", [])))
    if "timetable_types" in value:
        return ("timetable", value.get("total_entries"), value.get("timetable_types"))
    if "diff_schema_version" in value:
        return ("diff", value.get("mode"), value.get("values_status"), value.get("base_version_number"), value.get("target_version_number"), value.get("total_changes"))
    if "run_id" in value and "dag_versions" in value:
        return ("grid_run", value.get("run_id"), value.get("dag_id"), value.get("state"), len(value.get("dag_versions") or []))
    if "id" in value and "label" in value:
        return ("node", value.get("id"), value.get("label"))
    return value
ref_norm, rust_norm = norm(load(rp)), norm(load(gp))
if ref_norm != rust_norm:
    print(f"body want {str(ref_norm)[:220]} got {str(rust_norm)[:220]}", file=sys.stderr)
    sys.exit(1)
PY
      then
        echo "${user%%:*} GET $ui differs from $ref (statuses REF=$want RUST=$got)"
        failed=$((failed + 1))
      fi
    done <<'PAIRS'
/ui/api/dags?query=|/ui/dags
/ui/api/dags/folders|/ui/dags/folders
/ui/api/dags/timetable_types?query=|/ui/dags/timetable_types
/ui/api/dags/run_state_counts?query=dag_ids%3Dui_parity_healthy%26dag_ids%3Dui_parity_failed|/ui/dags/run_state_counts?dag_ids=ui_parity_healthy&dag_ids=ui_parity_failed
/ui/api/dags/recent_task_state_counts?query=dag_run_ids%3D999999|/ui/dags/recent_task_instance_state_counts?dag_run_ids=999999
/ui/api/detail/dags?query=|/ui/dags
/ui/api/detail/dag/ui_parity_healthy|/api/v2/dags/ui_parity_healthy/details
/ui/api/detail/dag/ui_parity_healthy/tasks|/api/v2/dags/ui_parity_healthy/tasks
/ui/api/detail/dag/ui_parity_healthy/task/extract|/api/v2/dags/ui_parity_healthy/tasks/extract
/ui/api/detail/grid_summaries/ui_parity_healthy?run_ids=seed|/ui/grid/ti_summaries/ui_parity_healthy?run_ids=seed
/ui/api/dag_code/ui_parity_healthy/versions?query=|/api/v2/dags/ui_parity_healthy/dagVersions
/ui/api/dag_code/ui_parity_healthy/source|/api/v2/dagSources/ui_parity_healthy
/ui/api/dag_code/ui_parity_healthy/source?version_number=1|/api/v2/dagSources/ui_parity_healthy?version_number=1
/ui/api/dag_code/ui_parity_healthy/versions/diff?query=base_version_number%3D1%26target_version_number%3D1|/api/v2/dags/ui_parity_healthy/dagVersions/diff?base_version_number=1&target_version_number=1
/ui/api/grid/runs/ui_parity_healthy?query=|/ui/grid/runs/ui_parity_healthy
/ui/api/grid/structure/ui_parity_healthy?query=|/ui/grid/structure/ui_parity_healthy
/ui/api/grid/ti_summaries/ui_parity_healthy?run_ids=seed|/ui/grid/ti_summaries/ui_parity_healthy?run_ids=seed
/ui/api/detail/dag/missing|/api/v2/dags/missing/details
/ui/api/detail/dag/missing/tasks|/api/v2/dags/missing/tasks
/ui/api/detail/dag/missing/task/extract|/api/v2/dags/missing/tasks/extract
/ui/api/dag_code/missing/versions?query=|/api/v2/dags/missing/dagVersions
/ui/api/dag_code/missing/source|/api/v2/dagSources/missing
/ui/api/dag_code/missing/versions/diff?query=base_version_number%3D1%26target_version_number%3D1|/api/v2/dags/missing/dagVersions/diff?base_version_number=1&target_version_number=1
/ui/api/calendar/missing?query=|/ui/calendar/missing
/ui/api/grid/runs/missing?query=|/ui/grid/runs/missing
/ui/api/grid/runs/missing?query=order_by%3Drun_after|/ui/grid/runs/missing?order_by=run_after
/ui/api/grid/structure/missing?query=|/ui/grid/structure/missing
/ui/api/grid/ti_summaries/missing?run_ids=seed|/ui/grid/ti_summaries/missing?run_ids=seed
/ui/api/grid/ti_summaries/~?run_ids=seed|/ui/grid/ti_summaries/~?run_ids=seed
/ui/api/detail/grid_summaries/missing?run_ids=seed|/ui/grid/ti_summaries/missing?run_ids=seed
PAIRS
  done
  if tail -n +$((fallback_start + 1)) "$TMP/fallback" 2>/dev/null | grep -q '/ui/api'; then
    echo "teams-ui-reads: allowlisted server functions fell back to the original" >&2
    tail -n +$((fallback_start + 1)) "$TMP/fallback" >&2
    failed=$((failed + 1))
  fi
  echo "teams-ui-reads: $((checked - failed)) of $checked server function answers as 3.4.1's"
  start_front
  [ "$failed" = 0 ]
}

# The `/ui/api` Dag run, task instance and backfill server functions must answer like 3.4.1 in
# multi-team mode for an admin, a team_a viewer, and a multi-team op.
teams_ui_runs_reads() {
  local user token ui ref want got fallback_start failed=0 checked=0
  start_front AIRFLOW__RUST_UI__MODE=rust
  fallback_start="$(wc -l < "$TMP/fallback" 2>/dev/null || echo 0)"
  for user in root:rootpw viewer_a:vpw multi:mpw; do
    token="$(login "$REF" "${user%%:*}" "${user##*:}")"
    while IFS='|' read -r ui ref; do
      want="$(curl -sS -o "$TMP/want" -w '%{http_code}' -H "Authorization: Bearer $token" "$REF$ref")"
      got="$(curl -sS -o "$TMP/got" -w '%{http_code}' -H "Authorization: Bearer $token" "$RUST$ui")"
      checked=$((checked + 1))
      if ! python3 - "$want" "$TMP/want" "$got" "$TMP/got" "$ui" <<'PY'
import json, sys
want, rp, got, gp, ui = sys.argv[1:6]
if want != got:
    print(f"status want {want} got {got}", file=sys.stderr)
    sys.exit(1)
if want != "200":
    sys.exit(0)
def load(path):
    text = open(path).read()
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return [json.loads(line) for line in text.splitlines() if line.strip()]
summary_runs = ui.startswith("/ui/api/detail/dag/") and ui.split("?")[0].endswith("/runs")
summary_tis = ui.startswith("/ui/api/detail/dag/") and ui.split("?")[0].endswith("/task_instances")
def norm(value):
    if isinstance(value, list):
        items = [norm(item) for item in value]
        if len(items) == 1 and isinstance(items[0], tuple) and items[0][0] == "ti_summaries":
            return items[0]
        return items
    if not isinstance(value, dict):
        return value
    if "dags" in value:
        rows = value.get("dags") or []
        if rows and ("state_counts" in rows[0] or "recent_task_instance_state_counts" in rows[0]):
            return ("counts", sorted((r.get("dag_id"), r.get("state_counts") or r.get("recent_task_instance_state_counts")) for r in rows))
        return ("dags", value.get("total_entries"), sorted((r.get("dag_id"), r.get("team_name")) for r in rows))
    if "dag_run_id" in value and "dag_id" in value and "task_id" not in value:
        return ("dag_run", value.get("dag_id"), value.get("dag_run_id"), value.get("state"))
    if "dag_versions" in value:
        return ("versions", value.get("total_entries"), sorted((v.get("version_number"), v.get("bundle_version")) for v in value["dag_versions"]))
    if "tasks" in value:
        return ("tasks", value.get("total_entries"), sorted(t.get("task_id") for t in value["tasks"]))
    if "dag_runs" in value:
        rows = value.get("dag_runs") or []
        return ("dag_runs", value.get("total_entries"), sorted((r.get("dag_id"), r.get("dag_run_id"), r.get("state"), None if summary_runs else r.get("team_name")) for r in rows))
    if "task_instances" in value:
        rows = value.get("task_instances") or []
        if "dag_id" in value:
            return ("ti_summaries", value.get("run_id"), value.get("dag_id"), sorted((r.get("task_id"), r.get("state")) for r in rows))
        if summary_tis:
            return ("task_instances", value.get("total_entries"), sorted((r.get("dag_id"), r.get("dag_run_id"), r.get("task_id")) for r in rows))
        return ("task_instances", value.get("total_entries"), sorted((r.get("dag_id"), r.get("dag_run_id"), r.get("task_id"), r.get("try_number"), r.get("team_name")) for r in rows))
    if "backfills" in value:
        rows = value.get("backfills") or []
        return ("backfills", value.get("total_entries"), sorted((r.get("id"), r.get("dag_id"), r.get("dag_display_name")) for r in rows))
    if "backfill_dag_runs" in value:
        rows = value.get("backfill_dag_runs") or []
        return ("backfill_dag_runs", value.get("total_entries"), sorted((r.get("id"), r.get("backfill_id"), r.get("dag_id"), r.get("sort_ordinal"), r.get("exception_reason")) for r in rows))
    if "task_id" in value and "dag_run_id" in value:
        return ("task_instance", value.get("dag_id"), value.get("dag_run_id"), value.get("task_id"), value.get("try_number"), value.get("team_name"))
    if "dag_run_id" in value and "dag_id" in value:
        return ("dag_run", value.get("dag_id"), value.get("dag_run_id"), value.get("state"))
    if "from_date" in value and "id" in value and "dag_id" in value:
        return ("backfill", value.get("id"), value.get("dag_id"), value.get("dag_display_name"), value.get("is_paused"))
    if "task_id" in value:
        return ("task", value.get("task_id"))
    if "dag_id" in value and "team_name" in value:
        return ("details", value.get("dag_id"), value.get("team_name"), (value.get("latest_dag_version") or {}).get("version_number"))
    if "content" in value and "dag_id" in value:
        return ("source", value.get("dag_id"), value.get("language"), len(value.get("content") or ""))
    if "folders" in value:
        return ("folders", value.get("total_entries"), sorted((f.get("bundle_name"), f.get("folder")) for f in value["folders"]))
    if "timetable_types" in value:
        return ("timetable", value.get("total_entries"), value.get("timetable_types"))
    if "diff_schema_version" in value:
        return ("diff", value.get("mode"), value.get("values_status"), value.get("base_version_number"), value.get("target_version_number"), value.get("total_changes"))
    if "run_id" in value and "dag_versions" in value:
        return ("grid_run", value.get("run_id"), value.get("dag_id"), value.get("state"), len(value.get("dag_versions") or []))
    if "id" in value and "label" in value:
        return ("node", value.get("id"), value.get("label"))
    return value
ref_norm, rust_norm = norm(load(rp)), norm(load(gp))
if ref_norm != rust_norm:
    print(f"body want {str(ref_norm)[:240]} got {str(rust_norm)[:240]}", file=sys.stderr)
    sys.exit(1)
PY
      then
        echo "${user%%:*} GET $ui differs from $ref (statuses REF=$want RUST=$got)"
        failed=$((failed + 1))
      fi
    done <<'PAIRS'
/ui/api/backfills?query=dag_id%3Dui_parity_healthy|/ui/backfills?dag_id=ui_parity_healthy
/ui/api/backfills?query=dag_id%3Dui_parity_failed|/ui/backfills?dag_id=ui_parity_failed
/ui/api/backfills?query=dag_id%3Dmissing|/ui/backfills?dag_id=missing
/ui/api/backfills/981001|/api/v2/backfills/981001
/ui/api/backfills/981001/dag_runs?query=|/api/v2/backfills/981001/dag_runs
/ui/api/backfills/981002|/api/v2/backfills/981002
/ui/api/backfills/981999|/api/v2/backfills/981999
/ui/api/dag_runs?query=|/api/v2/dags/~/dagRuns
/ui/api/dag_runs?query=teams%3Dteam_b|/api/v2/dags/~/dagRuns?teams=team_b
/ui/api/dag_runs?query=teams%3Dteam_a|/api/v2/dags/~/dagRuns?teams=team_a
/ui/api/dag/ui_parity_healthy/runs?query=|/api/v2/dags/ui_parity_healthy/dagRuns
/ui/api/dag/ui_parity_healthy/runs?query=teams%3Dteam_b|/api/v2/dags/ui_parity_healthy/dagRuns?teams=team_b
/ui/api/dag/missing/runs?query=|/api/v2/dags/missing/dagRuns
/ui/api/task_instances?query=|/api/v2/dags/~/dagRuns/~/taskInstances
/ui/api/task_instances?query=teams%3Dteam_b|/api/v2/dags/~/dagRuns/~/taskInstances?teams=team_b
/ui/api/task_instances?query=teams%3Dteam_a|/api/v2/dags/~/dagRuns/~/taskInstances?teams=team_a
/ui/api/detail/dag/ui_parity_healthy/runs?query=|/api/v2/dags/ui_parity_healthy/dagRuns
/ui/api/detail/dag/ui_parity_healthy/run/seed|/api/v2/dags/ui_parity_healthy/dagRuns/seed
/ui/api/detail/dag/ui_parity_healthy/task_instances?query=|/api/v2/dags/ui_parity_healthy/dagRuns/~/taskInstances
/ui/api/detail/dag/missing/runs?query=|/api/v2/dags/missing/dagRuns
/ui/api/dag_run/ui_parity_healthy/seed|/api/v2/dags/ui_parity_healthy/dagRuns/seed
/ui/api/dag_run/ui_parity_healthy/seed/stats|/ui/dags/ui_parity_healthy/dagRuns/seed/stats
/ui/api/task_pages/task_instances/ui_parity_healthy/seed?query=|/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances
/ui/api/task_instance/ui_parity_healthy/seed/extract?map_index=-1&region=|/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract
/ui/api/task_instance/ui_parity_healthy/seed/extract/tries?map_index=-1&region=|/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/tries
/ui/api/task_instance/ui_parity_healthy/seed/extract/try/1?map_index=-1&region=|/api/v2/dags/ui_parity_healthy/dagRuns/seed/taskInstances/extract/tries/1
PAIRS
  done
  if tail -n +$((fallback_start + 1)) "$TMP/fallback" 2>/dev/null | grep -q '/ui/api'; then
    echo "teams-ui-runs-reads: allowlisted server functions fell back to the original" >&2
    tail -n +$((fallback_start + 1)) "$TMP/fallback" >&2
    failed=$((failed + 1))
  fi
  echo "teams-ui-runs-reads: $((checked - failed)) of $checked server function answers as 3.4.1's"
  start_front
  [ "$failed" = 0 ]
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
ui_roles
make_teams
compare roles-with-teams roles
run_case teams AIRFLOW__CORE__MULTI_TEAM=True "$USERS=root:admin,viewer_a:viewer:team_a,multi:op:team_b|team_a|ghost"
compare teams-reads teams_reads
# The RUST-side logins of the first pass are the only expected original hits.
[ "$(grep -vcE '/api/v2/version|/auth/token' "$TMP/fallback" || true)" = 0 ] || {
  echo "teams-reads: allowlisted routes fell back to the original" >&2
  cat "$TMP/fallback" >&2
  exit 1
}
teams_ui_reads
teams_ui_runs_reads
run_case all-admins AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=True "$USERS=root:admin,viewer_a:viewer,multi:op"
compare all-admins-api anonymous
ui_anonymous
