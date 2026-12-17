#!/usr/bin/env bash
# Shared shell setup for the UI parity harness. Not executable on its own.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STATE="$HERE/.state"
PROJECT="${UI_PARITY_PROJECT:-airflow-ui-parity}"

mkdir -p "$STATE"

# Fixture-only keys. They never leave .state (gitignored); regenerating them is safe because the
# stack starts from an empty metadata database.
if [ -z "${UI_PARITY_FERNET_KEY:-}" ] || [ -z "${UI_PARITY_JWT_SECRET:-}" ]; then
  if [ ! -f "$STATE/secrets.env" ]; then
    umask 077
    {
      echo "UI_PARITY_FERNET_KEY=$(openssl rand -base64 32 | tr '+/' '-_')"
      echo "UI_PARITY_JWT_SECRET=$(openssl rand -hex 32)"
    } > "$STATE/secrets.env"
  fi
  set -a
  # shellcheck disable=SC1091
  . "$STATE/secrets.env"
  set +a
fi
export UI_PARITY_FERNET_KEY UI_PARITY_JWT_SECRET
export UI_PARITY_IMAGE="${UI_PARITY_IMAGE:-ghcr.io/rodrigomcoelho/airflow-rust:0.1.1}"

ui_parity_compose() {
  local profiles=(--profile tools)
  if [ "${UI_PARITY_WITH_RUST:-0}" = "1" ]; then
    profiles+=(--profile rust)
  fi
  local files=(-f "$HERE/compose.yaml")
  if [ -n "${UI_PARITY_BASE_PATH:-}" ]; then
    files+=(-f "$HERE/compose.base-path.yaml")
  fi
  if [ "${UI_PARITY_TEAMS:-0}" = "1" ]; then
    files+=(-f "$HERE/compose.teams.yaml")
  fi
  docker compose -p "$PROJECT" "${files[@]}" "${profiles[@]}" "$@"
}

ui_parity_psql() {
  ui_parity_compose exec -T postgres psql -U airflow -d airflow -X -q -v ON_ERROR_STOP=1 "$@"
}

ui_parity_node() {
  if command -v node >/dev/null 2>&1; then
    node "$@"
  else
    bun "$@"
  fi
}

ui_parity_playwright() {
  (
    cd "$HERE"
    if command -v npm >/dev/null 2>&1; then
      npm exec -- playwright "$@"
    else
      bunx playwright "$@"
    fi
  )
}
