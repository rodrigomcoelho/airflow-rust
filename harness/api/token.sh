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
