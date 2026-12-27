#!/usr/bin/env bash
# `POST connections/defaults` on the original and on the Rust front door: same status, same
# `connection` rows (secrets compared as the API returns them), same audit row.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
FALLBACK_LOG=/tmp/default-connections-fallback.log
rm -f "$FALLBACK_LOG"
kill_own target/debug/run-original-stack
trap 'kill_own target/debug/run-original-stack' EXIT
(PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/default-connections-front.log 2>&1 &)
for _ in $(seq 1 90); do
  code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
  [ "$code" = "200" ] && break
  sleep 2
done
[ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
TOKEN="$(cat .dev-token)"

run() {
  local base="$1" out="$2"
  sh scripts/db-reset.sh >/dev/null
  # One connection already there, one missing from the defaults, to prove neither is touched.
  psql_q "delete from connection;
          insert into connection (conn_id, conn_type, host, is_encrypted, is_extra_encrypted) values
            ('http_default', 'mine', 'kept', false, false),
            ('not_a_default', 'generic', null, false, false)" >/dev/null
  {
    printf 'no token %s\n' "$(curl -sS -o /dev/null -w '%{http_code}' -X POST "$base/api/v2/connections/defaults")"
    for attempt in first again; do
      printf '%s %s\n' "$attempt" "$(curl -sS -w ' %{http_code}' -X POST \
        -H "Authorization: Bearer $TOKEN" "$base/api/v2/connections/defaults")"
    done
    psql_q "select conn_id, conn_type, description, host, login, schema, port, password is null,
                   is_encrypted, extra is null, is_extra_encrypted, team_name
              from connection order by conn_id"
    # The values are encrypted with a random token: read them back decrypted, through the API.
    curl -sSf -H "Authorization: Bearer $TOKEN" \
      "http://localhost:8080/api/v2/connections?limit=100&order_by=connection_id"
    printf '\n'
    psql_q "select event, owner, dag_id, extra, count(*) from log
             where event = 'create_default_connections' group by 1, 2, 3, 4"
  } > "$out"
}

run http://localhost:8080 /tmp/default-connections-original.txt
run http://localhost:18080 /tmp/default-connections-rust.txt
diff /tmp/default-connections-original.txt /tmp/default-connections-rust.txt
grep -c . /tmp/default-connections-rust.txt
grep -q '^first  204' /tmp/default-connections-rust.txt
[ ! -s "$FALLBACK_LOG" ] || { echo "the front door reached the original:" >&2; cat "$FALLBACK_LOG" >&2; exit 1; }
