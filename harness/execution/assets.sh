#!/usr/bin/env bash
# E12: asset lookups (`/execution/assets/{by-name,by-uri,by-alias}`) match the reference.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

BASE="${1:-http://localhost:8080}"
NATIVE="${2:-http://localhost:18093}"
SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
mint() {
  local sub="$1" now exp header payload sig
  now=$(date +%s)
  exp=$((now + 3600))
  header=$(printf '{"alg":"HS512","kid":"not-used","typ":"JWT"}' | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  payload=$(printf '{"sub":"%s","scope":"execution","jti":"%s","iss":"airflow","aud":"urn:airflow.apache.org:task","nbf":%s,"exp":%s,"iat":%s}' \
    "$sub" "$(uuidgen | tr -d '-')" "$now" "$exp" "$now" | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  sig=$(printf '%s.%s' "$header" "$payload" | openssl dgst -sha512 -hmac "$SECRET" -binary | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  printf '%s.%s.%s' "$header" "$payload" "$sig"
}
quote() { python3 -c "import urllib.parse,sys;print(urllib.parse.quote(sys.argv[1], safe=''))" "$1"; }
hit() { curl -sS -H "Authorization: Bearer $TOKEN" -w '\n<<%{http_code}>>\n' "$1$2"; }

sh scripts/db-reset.sh >/dev/null
pkill -f airflow-execution 2>/dev/null || true
(sh scripts/run-rust-execution.sh > /tmp/assets-execution.log 2>&1 &)
for _ in $(seq 1 30); do
  curl -s -o /dev/null -m 1 http://localhost:18093/execution/health && break
  sleep 1
done
cleanup() { pkill -f airflow-execution 2>/dev/null || true; }
trap cleanup EXIT

TOKEN=$(mint "$(uuidgen | tr 'A-Z' 'a-z')")
read -r NAME URI <<<"$(psql_q "select a.name || ' ' || a.uri from asset a join asset_active aa on aa.name = a.name and aa.uri = a.uri order by a.id limit 1")"
ALIAS=$(psql_q "select name from asset_alias order by id limit 1")

fail=0
compare() {
  local label="$1" path="$2"
  local reference native
  reference=$(hit "$BASE" "$path")
  native=$(hit "$NATIVE" "$path")
  if [ "$reference" != "$native" ]; then
    echo "MISMATCH $label:" >&2
    echo "  reference $reference" >&2
    echo "  native    $native" >&2
    fail=1
  fi
}

compare "by-name" "/execution/assets/by-name?name=$(quote "$NAME")"
compare "by-uri" "/execution/assets/by-uri?uri=$(quote "$URI")"
compare "by-alias" "/execution/assets/by-alias?alias_name=$(quote "$ALIAS")"
compare "unknown name" "/execution/assets/by-name?name=nope"
compare "unknown uri" "/execution/assets/by-uri?uri=s3://nope"
compare "unknown alias" "/execution/assets/by-alias?alias_name=nope"

# The 422 body shape is the port's simple one (ADR-037); the status must match.
status() { grep -o '<<[0-9]*>>' | tr -d '<>'; }
[ "$(hit "$BASE" "/execution/assets/by-name" | status)" = "$(hit "$NATIVE" "/execution/assets/by-name" | status)" ] || {
  echo "MISMATCH missing param status" >&2; fail=1; }

echo "assets: name=$NAME alias=$ALIAS"
[ "$fail" = "0" ] && echo "ASSETS MATCH"
exit "$fail"
