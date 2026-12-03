#!/usr/bin/env bash
# E7: variables and connections on the Execution API — same bodies as the reference, and a write
# made by either side is read by the other.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

BASE="${1:-http://localhost:8080}"
NATIVE="${2:-http://localhost:18093}"
REST="${3:-$(cat rust/.dev-token)}"
SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
COMPOSE="docker compose -p airflow-original -f docker-compose.yaml -f compose.harness.yaml"

psql_q() {
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1"
}

mint() {
  local scope="$1" now exp header payload sig
  now=$(date +%s)
  exp=$((now + 3600))
  header=$(printf '{"alg":"HS512","kid":"not-used","typ":"JWT"}' | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  payload=$(printf '{"sub":"00000000-0000-0000-0000-000000000001","scope":"%s","jti":"%s","iss":"airflow","aud":"urn:airflow.apache.org:task","nbf":%s,"exp":%s,"iat":%s}' \
    "$scope" "$(uuidgen | tr -d '-')" "$now" "$exp" "$now" | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  sig=$(printf '%s.%s' "$header" "$payload" | openssl dgst -sha512 -hmac "$SECRET" -binary | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  printf '%s.%s.%s' "$header" "$payload" "$sig"
}

hit() {
  local base="$1" token="$2" method="$3" path="$4" body="${5:-}"
  printf '### %s %s\n' "$method" "$path"
  if [ -n "$body" ]; then
    curl -sS -X "$method" -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
      -d "$body" -w '\n<<%{http_code}>>\n' "$base$path"
  else
    curl -sS -X "$method" -H "Authorization: Bearer $token" -w '\n<<%{http_code}>>\n' "$base$path"
  fi
}

capture() {
  local base="$1" out="$2" token="$3" workload="$4"
  {
    hit "$base" "$token" GET /execution/variables/keys
    hit "$base" "$token" GET '/execution/variables/keys?prefix=canary'
    hit "$base" "$token" GET '/execution/variables/keys?limit=1&offset=1'
    hit "$base" "$token" GET '/execution/variables/keys?prefix=canary_enc'
    for key in canary_encrypted plain_utf8 json_var missing_var; do
      hit "$base" "$token" GET "/execution/variables/$key"
    done
    for id in canary_http weird_extra missing_conn; do
      hit "$base" "$token" GET "/execution/connections/$id"
    done
    hit "$base" "$workload" GET /execution/variables/canary_encrypted
    hit "$base" "$workload" GET /execution/connections/canary_http
  } > "$out"
}

sh scripts/db-reset.sh >/dev/null

# Fixtures that the seed does not carry; the reference writes them so the native read faces real
# Fernet ciphertext.
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"connection_id":"canary_http","conn_type":"http","host":"example.com","login":"user","password":"pa:ss@word","port":8080,"schema":"https","extra":"{\"x\": 1, \"verify\": false}"}' \
  "$BASE/api/v2/connections"
curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"connection_id":"weird_extra","conn_type":"generic","extra":"{\"b\":1,\"a\": 2, \"arr\":[1,2]}"}' \
  "$BASE/api/v2/connections"

TOKEN=$(mint execution)
WORKLOAD=$(mint workload)
curl -sS -o /dev/null -X PUT -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"val":"olá %_\\ \"x\"","description":"plain"}' "$BASE/execution/variables/plain_utf8"
curl -sS -o /dev/null -X PUT -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"val":"{\"b\": 1, \"a\": [1, 2]}","description":null}' "$BASE/execution/variables/json_var"

pkill -f "airflow-execution" 2>/dev/null || true
(sh scripts/run-rust-execution.sh > /tmp/execution.log 2>&1 &)
for _ in $(seq 1 30); do
  code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' "$NATIVE/execution/health" || true)
  [ "$code" = "200" ] && break
  sleep 1
done

capture "$BASE" /tmp/secrets-original.txt "$TOKEN" "$WORKLOAD"
capture "$NATIVE" /tmp/secrets-native.txt "$TOKEN" "$WORKLOAD"
diff -u /tmp/secrets-original.txt /tmp/secrets-native.txt && echo "SECRET ROUTES MATCH"

# Cross-write: ciphertext written by one side must be readable by the other.
fail=0
check() {
  if [ "$1" != "$2" ]; then
    echo "MISMATCH: $3: expected [$2], got [$1]"
    fail=1
  fi
}

curl -sS -o /dev/null -X PUT -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"val":"same-plaintext","description":"same-description"}' "$NATIVE/execution/variables/cross_rust"
check "$(curl -sS -H "Authorization: Bearer $TOKEN" "$BASE/execution/variables/cross_rust")" \
  '{"key":"cross_rust","value":"same-plaintext"}' "reference reads a native write"

curl -sS -o /dev/null -X PUT -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"val":"same-plaintext","description":"same-description"}' "$BASE/execution/variables/cross_python"
check "$(curl -sS -H "Authorization: Bearer $TOKEN" "$NATIVE/execution/variables/cross_python")" \
  '{"key":"cross_python","value":"same-plaintext"}' "native reads a reference write"

check "$(psql_q "select is_encrypted, description from variable where key='cross_python'")" \
  "$(psql_q "select is_encrypted, description from variable where key='cross_rust'")" \
  "native PUT stores the same encryption flag and description"

check "$(psql_q "select length(val) from variable where key='cross_python'")" \
  "$(psql_q "select length(val) from variable where key='cross_rust'")" \
  "native PUT stores the same ciphertext length"

curl -sS -o /dev/null -X DELETE -H "Authorization: Bearer $TOKEN" "$NATIVE/execution/variables/cross_rust"
check "$(curl -sS -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $TOKEN" "$BASE/execution/variables/cross_rust")" \
  "404" "reference sees a native delete"

curl -sS -o /dev/null -X DELETE -H "Authorization: Bearer $TOKEN" "$BASE/execution/variables/cross_python"
check "$(curl -sS -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $TOKEN" "$NATIVE/execution/variables/cross_python")" \
  "404" "native sees a reference delete"

pkill -f "airflow-execution" 2>/dev/null || true
[ "$fail" = "0" ] && echo "SECRET WRITES INTEROPERATE"
exit "$fail"
