#!/usr/bin/env bash
# Refused tokens: Airflow 3.4.1 and the front door must give the same status and body for every
# kind of bad credential, on each native route family. The Rust UI's server functions have no
# reference route, so they are held to the answer of `/api/v2/dags`.
#
# Starts its own containers and needs `cargo build -p airflow-api-server` first.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

NET=airflow-token
PG_PORT="${TOKEN_PG_PORT:-18960}"
REF_PORT="${TOKEN_REF_PORT:-18958}"
RUST_PORT="${TOKEN_RUST_PORT:-18959}"
REF="http://localhost:$REF_PORT"
RUST="http://localhost:$RUST_PORT"
SECRET=token-harness-secret-token-harness-secret-token-harness-secret-token
TMP="$(mktemp -d)"
FRONT=""

cleanup() {
  [ -z "$FRONT" ] || { kill "$FRONT" && wait "$FRONT"; } 2>/dev/null || true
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

docker network create "$NET" >/dev/null
docker run -d --name "$NET-pg" --network "$NET" -p "127.0.0.1:$PG_PORT:5432" \
  -e POSTGRES_USER=airflow -e POSTGRES_PASSWORD=airflow -e POSTGRES_DB=airflow postgres:16 >/dev/null
until docker exec "$NET-pg" pg_isready -h 127.0.0.1 -U airflow >/dev/null 2>&1; do sleep 1; done

settings=(
  "AIRFLOW__CORE__AUTH_MANAGER=airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager"
  "AIRFLOW__API_AUTH__JWT_SECRET=$SECRET"
  "AIRFLOW__API_AUTH__JWT_LEEWAY=60"
  "AIRFLOW__API__SECRET_KEY=token-harness"
)
env_args=()
for entry in "${settings[@]}"; do env_args+=(-e "$entry"); done
docker run -d --name "$NET-api" --network "$NET" -p "127.0.0.1:$REF_PORT:8080" "${env_args[@]}" \
  -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
  -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@$NET-pg/airflow" \
  --entrypoint bash "${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.1}" -c \
  'airflow db migrate; airflow users create -u root -p rootpw -f a -l b -r Admin -e a@example.com
   airflow users create -u gone -p gonepw -f a -l b -r Admin -e gone@example.com
   exec airflow api-server --workers 1' >/dev/null
wait_for "$REF"
env "${settings[@]}" PORT="$RUST_PORT" AIRFLOW__RUST_UI__MODE=rust \
  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@localhost:$PG_PORT/airflow" \
  RUST_FALLBACK_LOG="$TMP/fallback" \
  RUST_ORIGINAL_COMMAND="python3 scripts/port-forward.py {port} 127.0.0.1 $REF_PORT" \
  target/debug/run-original-stack > "$TMP/front.log" 2>&1 &
FRONT=$!
wait_for "$RUST"

# mint <secret> <claims to change>
mint() {
  python3 - "$1" "$2" <<'PY'
import base64, hashlib, hmac, json, sys, time
b64 = lambda raw: base64.urlsafe_b64encode(raw).rstrip(b"=")
now = int(time.time())
claims = {"sub": "1", "aud": "apache-airflow", "iat": now, "nbf": now, "exp": now + 600}
claims.update(json.loads(sys.argv[2]))
claims = {name: value for name, value in claims.items() if value is not None}
body = b".".join(b64(json.dumps(part).encode()) for part in ({"alg": "HS512", "typ": "JWT"}, claims))
print((body + b"." + b64(hmac.new(sys.argv[1].encode(), body, hashlib.sha512).digest())).decode())
PY
}
GOOD="$(mint "$SECRET" '{}')"
EXPIRED="$(mint "$SECRET" '{"iat": 1000, "nbf": 1000, "exp": 2000}')"
REVOKED="$(mint "$SECRET" '{"jti": "0123456789abcdef0123456789abcdef"}')"
BAD_AUDIENCE="$(mint "$SECRET" '{"aud": "other"}')"
# An account deactivated after its token was issued; it is never used while active, so the
# reference's 30 s user cache cannot answer for it.
GONE_ID="$(docker exec "$NET-pg" psql -U airflow -At -c \
  "update ab_user set active = false where username = 'gone' returning id" | head -1)"
INACTIVE="$(mint "$SECRET" "{\"sub\": \"$GONE_ID\"}")"
curl -sS -o /dev/null -H "Authorization: Bearer $REVOKED" "$REF/api/v2/auth/logout"

# name|Authorization header|_token cookie
REFUSED="none||
garbage|Bearer not.a.token|
lowercase garbage|bearer not.a.token|
wrong secret|Bearer $(mint other-secret '{}')|
wrong audience|Bearer $(mint "$SECRET" '{"aud": "other"}')|
no nbf|Bearer $(mint "$SECRET" '{"nbf": null}')|
no sub|Bearer $(mint "$SECRET" '{"sub": null}')|
not valid yet|Bearer $(mint "$SECRET" '{"nbf": 4000000000}')|
expired|Bearer $EXPIRED|
expired and wrong audience|Bearer $(mint "$SECRET" '{"aud": "other", "exp": 2000}')|
revoked|Bearer $REVOKED|
inactive account|Bearer $INACTIVE|
inactive account cookie||$INACTIVE
empty bearer|Bearer |
other scheme|Basic abc|
garbage cookie||not.a.token
expired cookie||$EXPIRED
revoked cookie||$REVOKED
empty bearer, garbage cookie|Bearer |not.a.token
garbage bearer, good cookie|Bearer not.a.token|$GOOD
expired bearer, good cookie|Bearer $EXPIRED|$GOOD"
ACCEPTED="good|Bearer $GOOD|
lowercase|bearer $GOOD|
cookie||$GOOD
empty bearer, good cookie|Bearer |$GOOD
other scheme, good cookie|Basic abc|$GOOD
good bearer, garbage cookie|Bearer $GOOD|not.a.token"

RUN='/api/v2/dags/d/dagRuns/r'
ROUTES="GET /api/v2/assets
GET /api/v2/assets/1
GET /api/v2/assets/events
POST /api/v2/assets/1/materialize
GET /api/v2/backfills?dag_id=d
POST /api/v2/backfills
POST /api/v2/backfills/dry_run
GET /api/v2/config
GET /api/v2/connections
DELETE /api/v2/connections/c
GET /api/v2/dagBundles
GET /api/v2/dags
PATCH /api/v2/dags/d
GET /api/v2/dags/d/details
POST /api/v2/dags/d/favorite
GET /api/v2/dags/d/tasks
GET /api/v2/dags/d/dagVersions
GET /api/v2/dags/d/dagRuns
GET /api/v2/dags/d/dagRuns?cursor=x
GET /api/v2/dags/~/dagRuns
GET /api/v2/dags/~/dagVersions
POST /api/v2/dags/d/dagRuns
POST /api/v2/dags/d/clearTaskInstances
GET $RUN
GET $RUN/taskInstances
GET $RUN/taskInstances?cursor=x
GET /api/v2/dags/~/dagRuns/r/taskInstances
GET /api/v2/dags/~/dagRuns/r/taskInstances?cursor=x
GET $RUN/taskInstances/t/logs/1
GET $RUN/taskInstances/t/xcomEntries
GET $RUN/taskInstances/t/xcomEntries?exclude_internal_keys=true
GET /api/v2/dags/~/dagRuns/r/taskInstances/t/xcomEntries
GET $RUN/taskInstances/t/state-store
GET $RUN/hitlDetails
GET /api/v2/dags/~/dagRuns/r/hitlDetails
GET /api/v2/dags/d/dagRuns/r/upstreamAssetEvents
GET /api/v2/dagSources/d
GET /api/v2/dagStats
GET /api/v2/dagTags
GET /api/v2/dagWarnings
GET /api/v2/eventLogs
GET /api/v2/eventLogs/1
GET /api/v2/importErrors
GET /api/v2/importErrors/1
GET /api/v2/jobs
GET /api/v2/plugins
GET /api/v2/pools
PATCH /api/v2/pools/p
GET /api/v2/providers
GET /api/v2/variables
GET /ui/auth/me
POST /ui/auth/token"

# Route glue prechecks (readable-Dag filtering): refused credentials must be answered natively
# before they can reach the original.
PRECHECK_ROUTES="GET /api/v2/assets
GET /api/v2/assets/events
GET /api/v2/backfills?dag_id=d
GET /api/v2/dagBundles
GET /api/v2/dags
GET /api/v2/dags/~/dagRuns
GET /api/v2/dags/~/dagVersions
GET /api/v2/dags/~/dagRuns/r/taskInstances
GET /api/v2/dags/~/dagRuns/r/taskInstances?cursor=x
GET /api/v2/dags/~/dagRuns/r/taskInstances/t/xcomEntries
GET /api/v2/dags/~/dagRuns/r/hitlDetails
GET /api/v2/dags/d/dagRuns
GET /api/v2/dags/d/dagRuns?cursor=x
GET /api/v2/dags/d/dagRuns/r/taskInstances?cursor=x
GET /api/v2/dags/d/dagRuns/r/taskInstances/t/xcomEntries?exclude_internal_keys=true
GET /api/v2/dags/d/dagRuns/r/upstreamAssetEvents
GET /api/v2/dagSources/d
GET /api/v2/dagStats
GET /api/v2/dagTags
GET /api/v2/dagWarnings
GET /api/v2/eventLogs
GET /api/v2/eventLogs/1
GET /api/v2/importErrors
GET /api/v2/importErrors/1"

# call <base> <method> <path> <authorization> <cookie>: the body, the status, then the cookies set
call() {
  local args=(-X "$2")
  [ "$2" = GET ] || args+=(-H 'Content-Type: application/json' -d '{}')
  [ -z "$4" ] || args+=(-H "Authorization: $4")
  [ -z "$5" ] || args+=(-H "Cookie: _token=$5")
  curl -sS -m 20 -D "$TMP/headers" -w '\n%{http_code}\n' "${args[@]}" "$1$3"
  tr -d '\r' < "$TMP/headers" | grep -i '^set-cookie:' | sed -E 's/expires=[^;]*;/expires=*;/I' | sort || true
}

rest() {
  local method path name header cookie
  while read -r method path; do
    while IFS='|' read -r name header cookie; do
      echo "### $method $path: $name"
      call "$1" "$method" "$path" "$header" "$cookie"
    done <<< "$REFUSED"
  done <<< "$ROUTES"
  for path in /api/v2/dags /api/v2/pools /ui/auth/me; do
    while IFS='|' read -r name header cookie; do
      echo "### GET $path: $name"
      call "$1" GET "$path" "$header" "$cookie"
    done <<< "$ACCEPTED"
  done
}
rest "$REF" > "$TMP/ref"
rest "$RUST" > "$TMP/rust"
diff "$TMP/ref" "$TMP/rust"
echo "tokens: $(grep -c '^###' "$TMP/ref") answers identical," \
  "$(grep -vc /api/v2/version "$TMP/fallback" || true) from the original"
# Refused credentials must be answered natively before any readable-Dag proxy precheck.
while read -r method path; do
  if grep -qxF "$method $path" "$TMP/fallback"; then
    echo "refused credential reached the original: $method $path" >&2
    exit 1
  fi
done <<< "$PRECHECK_ROUTES"

failed=0 checked=0
while read -r path; do
  while IFS='|' read -r name header cookie; do
    want="$(call "$REF" GET /api/v2/dags "$header" "$cookie")"
    got="$(call "$RUST" GET "$path" "$header" "$cookie")"
    detail="$(head -1 <<< "$want" | python3 -c 'import json, sys; print(json.load(sys.stdin)["detail"])')"
    checked=$((checked + 1))
    if [ "$(sed -n 2p <<< "$want")" != "$(sed -n 2p <<< "$got")" ] || ! grep -qF "$detail" <<< "$got"; then
      echo "$path: $name: want $(tr '\n' ' ' <<< "$want") got $(tr '\n' ' ' <<< "$got" | cut -c1-200)"
      failed=$((failed + 1))
    fi
  done <<< "$REFUSED"
done <<< "/ui/api/config
/ui/api/dags
/ui/api/detail/dag/d
/ui/api/dashboard/dag_stats
/ui/api/grid/runs/d?query=
/ui/api/grid/ti_summaries/d?run_ids=r
/ui/api/admin/jobs"
echo "UI server functions: $((checked - failed)) of $checked refusals as the API's"
[ "$failed" = 0 ]

# One request through Python's HTTP client so repeated Cookie headers stay separate lines
# (`curl` may combine them); output is the status and response body.
multi_header() {
  python3 - "$@" <<'PY'
import http.client, sys, urllib.parse
base, method, path = sys.argv[1:4]
headers = sys.argv[4:]
parts = urllib.parse.urlsplit(base)
conn = http.client.HTTPConnection(parts.hostname, parts.port, timeout=20)
conn.putrequest(method, path, skip_host=True, skip_accept_encoding=True)
conn.putheader("Host", parts.netloc)
for header in headers:
    name, value = header.split(":", 1)
    conn.putheader(name.strip(), value.strip())
conn.endheaders()
response = conn.getresponse()
body = response.read().decode("utf-8", "replace")
print(f"{response.status} {body}")
PY
}

# request_line <label> <base> <method> <path> [curl header arguments...]
request_line() {
  local label="$1" base="$2" method="$3" path="$4"
  shift 4
  local out="$TMP/body" status
  status="$(curl -sS -o "$out" -w '%{http_code}' -X "$method" "$@" "$base$path")"
  printf '%s %s %s\n' "$label" "$status" "$(cat "$out")"
}

# multi_line <label> <base> <method> <path> [Header: value ...]
multi_line() {
  local label="$1" base="$2" method="$3" path="$4"
  shift 4
  printf '%s %s\n' "$label" "$(multi_header "$base" "$method" "$path" "$@")"
}

# Token choice follows the browser's cookie order: the first `_token` sees the most specific
# path, across one or several Cookie headers; the raw value is parsed like Starlette's
# cookie_parser (trim and quoted escapes included).
selection_cases() {
  local base="$1"
  request_line good-first "$base" GET /ui/auth/me \
    -H "Cookie: _token=$GOOD; _token=$BAD_AUDIENCE"
  request_line bad-first "$base" GET /ui/auth/me \
    -H "Cookie: _token=$BAD_AUDIENCE; _token=$GOOD"
  multi_line good-first-two-headers "$base" GET /ui/auth/me \
    "Cookie: _token=$GOOD" "Cookie: _token=$BAD_AUDIENCE"
  multi_line bad-first-two-headers "$base" GET /ui/auth/me \
    "Cookie: _token=$BAD_AUDIENCE" "Cookie: _token=$GOOD"
  request_line quoted-and-spaced "$base" GET /ui/auth/me \
    -H "Cookie: a=1; _token = \"$GOOD\" ; b=2"
  request_line empty-first "$base" GET /ui/auth/me \
    -H "Cookie: _token=; _token=$GOOD"
}
selection_cases "$REF" > "$TMP/selection.ref"
selection_cases "$RUST" > "$TMP/selection.rust"
diff "$TMP/selection.ref" "$TMP/selection.rust"
for label in good-first quoted-and-spaced; do
  grep -q "^$label 200 " "$TMP/selection.ref"
  grep -q "^$label 200 " "$TMP/selection.rust"
done
for label in bad-first; do
  grep -q "^$label 403 {\"detail\":\"Invalid JWT token\"}$" "$TMP/selection.ref"
  grep -q "^$label 403 {\"detail\":\"Invalid JWT token\"}$" "$TMP/selection.rust"
done
grep -q '^empty-first 401 {"detail":"Not authenticated"}$' "$TMP/selection.ref"
grep -q '^empty-first 401 {"detail":"Not authenticated"}$' "$TMP/selection.rust"
grep -q '^good-first-two-headers 200 ' "$TMP/selection.ref"
grep -q '^good-first-two-headers 200 ' "$TMP/selection.rust"
grep -q '^bad-first-two-headers 403 {"detail":"Invalid JWT token"}$' "$TMP/selection.ref"
grep -q '^bad-first-two-headers 403 {"detail":"Invalid JWT token"}$' "$TMP/selection.rust"
echo "multi-cookie selection: $(wc -l < "$TMP/selection.ref") cases identical"

# Logout revokes every distinct `_token` cookie (bearer first, deduplicated, capped at five).
mint_jti() {
  mint "$SECRET" "{\"jti\":\"$1\"}"
}

probe_token() {
  local base="$1" token="$2" out="$TMP/body" status
  status="$(curl -sS -o "$out" -w '%{http_code}' \
    -H "Authorization: Bearer $token" "$base/ui/auth/me")"
  printf '%s %s' "$status" "$(cat "$out")"
}

logout_status() {
  local base="$1"
  shift
  curl -sS -o "$TMP/body" -w '%{http_code}' -X GET "$@" "$base/api/v2/auth/logout"
}

logout_cases() {
  local base="$1" side="$2" a b c d status probe_a probe_b
  a="$(mint_jti "logout-$side-a")"
  b="$(mint_jti "logout-$side-b")"
  echo "single-header pre $(probe_token "$base" "$a" | cut -d' ' -f1) $(probe_token "$base" "$b" | cut -d' ' -f1)"
  status="$(logout_status "$base" -H "Cookie: _token=$a; _token=$b")"
  echo "single-header logout $status post $(probe_token "$base" "$a" | cut -d' ' -f1) $(probe_token "$base" "$b" | cut -d' ' -f1)"

  c="$(mint_jti "logout-$side-c")"
  d="$(mint_jti "logout-$side-d")"
  echo "two-headers pre $(probe_token "$base" "$c" | cut -d' ' -f1) $(probe_token "$base" "$d" | cut -d' ' -f1)"
  status="$(multi_header "$base" GET /api/v2/auth/logout "Cookie: _token=$c" "Cookie: _token=$d" | cut -d' ' -f1)"
  echo "two-headers logout $status post $(probe_token "$base" "$c" | cut -d' ' -f1) $(probe_token "$base" "$d" | cut -d' ' -f1)"

  local tokens=() token header=""
  for token in 1 2 3 4 5 6; do
    token="$(mint_jti "logout-$side-cap-$token")"
    tokens+=("$token")
    [ -z "$header" ] || header="$header; "
    header="${header}_token=$token"
  done
  echo "cap pre $(probe_token "$base" "${tokens[0]}" | cut -d' ' -f1) $(probe_token "$base" "${tokens[5]}" | cut -d' ' -f1)"
  status="$(logout_status "$base" -H "Cookie: $header")"
  local post=""
  for token in "${tokens[@]}"; do
    post="$post $(probe_token "$base" "$token" | cut -d' ' -f1)"
  done
  echo "cap logout $status post$post"
}
logout_cases "$REF" ref > "$TMP/logout.ref"
logout_cases "$RUST" rust > "$TMP/logout.rust"
diff "$TMP/logout.ref" "$TMP/logout.rust"
cat > "$TMP/logout.want" <<'EOF'
single-header pre 200 200
single-header logout 307 post 403 403
two-headers pre 200 200
two-headers logout 307 post 403 403
cap pre 200 200
cap logout 307 post 403 403 403 403 403 200
EOF
diff "$TMP/logout.want" "$TMP/logout.ref"
echo "logout cookies: 6 cases identical"

# A revoked token is still accepted by signature verification up to jwt_leeway past its expiry,
# so a cleanup triggered by another logout must not delete its revocation yet: expired 10 s ago
# with leeway 60, it must stay revoked after a later logout.
now="$(python3 -c 'import time; print(int(time.time()))')"
leeway_token="$(mint "$SECRET" "{\"jti\":\"leeway-$$-$RANDOM\",\"iat\":$((now - 60)),\"nbf\":$((now - 60)),\"exp\":$((now - 10))}")"
cleaner_token="$(mint "$SECRET" "{\"jti\":\"cleaner-$$-$RANDOM\"}")"
{
  echo "leeway pre-ref $(probe_token "$REF" "$leeway_token" | cut -d' ' -f1)"
  echo "leeway pre-rust $(probe_token "$RUST" "$leeway_token" | cut -d' ' -f1)"
  echo "leeway revoke-rust $(logout_status "$RUST" -H "Authorization: Bearer $leeway_token")"
  echo "leeway cleanup-rust $(logout_status "$RUST" -H "Authorization: Bearer $cleaner_token")"
  echo "leeway post-ref $(probe_token "$REF" "$leeway_token")"
  echo "leeway post-rust $(probe_token "$RUST" "$leeway_token")"
} > "$TMP/leeway.got"
cat > "$TMP/leeway.want" <<'EOF'
leeway pre-ref 200
leeway pre-rust 200
leeway revoke-rust 307
leeway cleanup-rust 307
leeway post-ref 403 {"detail":"Invalid JWT token"}
leeway post-rust 403 {"detail":"Invalid JWT token"}
EOF
diff "$TMP/leeway.want" "$TMP/leeway.got"
echo "leeway cleanup: revoked token stays rejected through the grace window"
