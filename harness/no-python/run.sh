#!/usr/bin/env bash
# Which requests and commands still call into Python? Sends every HTTP operation and CLI command of
# 3.4.1 to the Rust binaries, with the original replaced by something that refuses, and prints the
# ones that tried to reach it (`RUST_FALLBACK_LOG`).
#
# The result must match `expected.txt`.
#
# Limits: one request per operation and command, path parameters and required arguments `1`, body
# `{}`, the admin user and the harness configuration, so proxies that depend on data, flags or
# configuration do not show. The UI runs in React mode, where every `/ui` data route proxies. Python children that
# run beside the Rust code (metadata, dag parsing, task runner) are not counted.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
BASE="http://localhost:18080"
TMP="$(mktemp -d)"
LOG="$TMP/fallback"
REPORT=/tmp/no-python.txt
cleanup() {
  kill_own target/debug/run-original-stack
  kill_own harness/no-python/refuse.py
  rm -rf "$TMP" /tmp/no-python-arg
  sh scripts/db-reset.sh >/dev/null
}
trap cleanup EXIT

$COMPOSE exec -T airflow-apiserver python - < harness/no-python/corpus.py > "$TMP/corpus"
sh scripts/db-reset.sh >/dev/null

kill_own target/debug/run-original-stack
(PORT=18080 RUST_FALLBACK_LOG="$LOG" RUST_ORIGINAL_COMMAND="python3 harness/no-python/refuse.py {port}" \
  sh scripts/run-rust-server.sh > /tmp/no-python-front.log 2>&1 &)
for _ in $(seq 1 90); do
  code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' "$BASE/api/v2/version" || true)
  [ "$code" = "200" ] && break
  sleep 2
done
[ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }
TOKEN="$(cat .dev-token)"
code=$(curl -s -o /dev/null -m 10 -w '%{http_code}' -H "Authorization: Bearer $TOKEN" "$BASE/api/v2/pools")
[ "$code" = "200" ] || { echo "the token is refused ($code): the sweep would measure nothing" >&2; exit 1; }

lines() { if [ -f "$LOG" ]; then wc -l < "$LOG"; else echo 0; fi; }

# `call METHOD TEMPLATE` prints the operation when the front door tried the original.
call() {
  local method="$1" template="$2" path before
  path=$(printf '%s' "$template" | sed -E 's/\{[^}]*\}/1/g')
  before=$(lines)
  local body=()
  case "$method" in POST | PUT | PATCH) body=(-H 'Content-Type: application/json' -d '{}') ;; esac
  # A timeout is a long answer (a log or a wait), not a proxy failure: the log still decides.
  curl -s -o /dev/null -m 10 -X "$method" -H "Authorization: Bearer $TOKEN" \
    ${body[@]+"${body[@]}"} "$BASE$path" || true
  [ "$(lines)" = "$before" ] || echo "http $method $template"
}

{
  # Logout revokes the token, so it goes last.
  grep '^http ' "$TMP/corpus" | grep -v logout > "$TMP/http"
  printf 'http GET %s\n' /docs /redoc /openapi.json /auth/login/ /security/users/list/ /pluginsv2/x >> "$TMP/http"
  grep '^http .*logout' "$TMP/corpus" >> "$TMP/http" || true
  while read -r _ method template; do call "$method" "$template"; done < "$TMP/http"

  # The CLI fallback ends in `docker compose exec`: a `docker` that does nothing keeps Python out.
  mkdir "$TMP/bin"
  printf '#!/bin/sh\nexit 99\n' > "$TMP/bin/docker"
  chmod +x "$TMP/bin/docker"
  grep '^cli ' "$TMP/corpus" | while IFS=$'\t' read -r command arguments; do
    command="${command#cli }"
    : > "$TMP/cli"
    # The timeout ends the native daemons, which run until stopped.
    # shellcheck disable=SC2086
    PATH="$TMP/bin:$PATH" RUST_FALLBACK_LOG="$TMP/cli" \
      timeout 10 sh scripts/run-rust-cli.sh $command $arguments >/dev/null 2>&1 < /dev/null || true
    [ ! -s "$TMP/cli" ] || echo "cli $command"
  done
} | LC_ALL=C sort > "$REPORT"

total_http=$(wc -l < "$TMP/http")
total_cli=$(grep -c '^cli ' "$TMP/corpus")
cat "$REPORT"
echo "python: $(grep -c '^http ' "$REPORT") of $total_http HTTP operations, $(grep -c '^cli ' "$REPORT") of $total_cli CLI commands"

# A proxy that appears or disappears changes this list: update it in the same pull request.
diff harness/no-python/expected.txt "$REPORT"
