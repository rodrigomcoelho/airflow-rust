#!/usr/bin/env bash
# Unported `airflow` CLI commands run through the fallback with the reference stdout, stderr and
# exit code, and every invocation writes exactly one `RUST_FALLBACK_LOG` line.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

MODE="${1:-original}"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

cli() {
  if [ "$MODE" = "--rust" ]; then
    RUST_FALLBACK_LOG="$TMP/fallback" sh scripts/run-rust-cli.sh "$@"
  else
    sh scripts/run-original-cli.sh "$@"
  fi
}

run() {
  local name="$1"
  shift
  printf '### %s\n' "$name"
  set +e
  cli "$@" > "$TMP/out" 2> "$TMP/err"
  local status=$?
  set -e
  echo "exit=$status"
  echo '--- stdout'
  cat "$TMP/out"
  echo '--- stderr'
  cat "$TMP/err"
}

{
  run providers-list providers list
  run plugins-list plugins list
  run users-create-incomplete users create --username x
  run jobs-check-local jobs check --local
} > "$TMP/report"

if [ "$MODE" = "--rust" ]; then
  if [ ! -f "$TMP/fallback" ]; then
    echo "the binary did not report its fallbacks" >&2
    exit 1
  fi
  printf '%s\n' \
    'providers list' \
    'plugins list' \
    'users create --username x' \
    'jobs check --local' > "$TMP/expected"
  if ! diff -u "$TMP/expected" "$TMP/fallback"; then
    echo "unexpected CLI fallback log" >&2
    exit 1
  fi
fi
cat "$TMP/report"
