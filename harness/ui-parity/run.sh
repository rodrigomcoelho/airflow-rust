#!/usr/bin/env bash
# Run the UI parity harness end to end.
#
#   bash harness/ui-parity/run.sh            # React baseline capture (always works)
#   bash harness/ui-parity/run.sh parity     # React vs Rust for the manifest routes
#   bash harness/ui-parity/run.sh teams      # React with SimpleAuthManager and two teams
#   bash harness/ui-parity/run.sh --keep ... # keep containers and the database
#
# `parity` with an empty route manifest still passes: the parity spec reports 0 routes, while the
# React baseline spec captures the smoke routes and proves the stack and login work.
set -euo pipefail
exec < /dev/null

MODE="react"
KEEP=0
PLAYWRIGHT_ARGS=()
for arg in "$@"; do
  case "$arg" in
    react|parity|teams) MODE="$arg" ;;
    --keep) KEEP=1 ;;
    *) PLAYWRIGHT_ARGS+=("$arg") ;;
  esac
done

# Before lib.sh, which picks the compose project and files from these.
if [ "$MODE" = "teams" ]; then
  export UI_PARITY_TEAMS=1
  export UI_PARITY_PROJECT="${UI_PARITY_PROJECT:-airflow-ui-parity-teams}"
  if [ "${UI_PARITY_TEAMS_RUST:-0}" = "1" ]; then
    export UI_PARITY_WITH_RUST=1
    export UI_PARITY_RUST_URL="${UI_PARITY_RUST_URL:-http://localhost:8081${UI_PARITY_BASE_PATH:-}}"
  fi
fi

# shellcheck disable=SC1091
. "$(dirname "${BASH_SOURCE[0]}")/scripts/lib.sh"

if ! [ -d "$HERE/node_modules/@playwright/test" ]; then
  echo "ui-parity: install the harness dependencies first: (cd harness/ui-parity && npm ci)" >&2
  echo "ui-parity: and install the browser: npx playwright install --with-deps chromium" >&2
  exit 2
fi

teardown() {
  local status=$?
  trap - EXIT
  if [ "$status" -ne 0 ]; then
    mkdir -p "$HERE/artifacts"
    ui_parity_compose ps > "$HERE/artifacts/docker-ps.txt" 2>&1 || true
    ui_parity_compose logs --no-color > "$HERE/artifacts/docker.log" 2>&1 || true
  fi
  if [ "$KEEP" = "0" ]; then
    ui_parity_compose down -v --remove-orphans >/dev/null 2>&1 || true
  fi
  exit "$status"
}
trap teardown EXIT

export UI_PARITY_REACT_URL="${UI_PARITY_REACT_URL:-http://localhost:8080${UI_PARITY_BASE_PATH:-}}"
if [ "$MODE" = "parity" ]; then
  export UI_PARITY_WITH_RUST=1
  export UI_PARITY_RUST_URL="${UI_PARITY_RUST_URL:-http://localhost:8081${UI_PARITY_BASE_PATH:-}}"
fi

bash "$HERE/scripts/stack-up.sh"

if [ "$MODE" = "react" ]; then
  if [ "${#PLAYWRIGHT_ARGS[@]}" -eq 0 ]; then
    ui_parity_playwright test tests/react-baseline.spec.ts
  else
    ui_parity_playwright test tests/react-baseline.spec.ts "${PLAYWRIGHT_ARGS[@]}"
  fi
elif [ "$MODE" = "teams" ]; then
  ui_parity_playwright test tests/teams ${PLAYWRIGHT_ARGS[@]+"${PLAYWRIGHT_ARGS[@]}"}
elif [ "${#PLAYWRIGHT_ARGS[@]}" -eq 0 ]; then
  ui_parity_playwright test
else
  ui_parity_playwright test "${PLAYWRIGHT_ARGS[@]}"
fi
