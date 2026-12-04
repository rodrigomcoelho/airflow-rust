#!/usr/bin/env bash
# Run the .env snippet from README.md and README.pt-BR.md in every supported shell.
# CI installs zsh and fish; locally, install fish and use the system zsh.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# Print the first fenced block that creates the .env file.
extract_env_block() {
  awk '
    /^```/ {
      if (block) {
        if (found) { printf "%s", body; exit }
        block = 0; body = ""; found = 0
      } else {
        block = 1
      }
      next
    }
    block {
      body = body $0 "\n"
      if ($0 ~ /AIRFLOW_UID=/) found = 1
    }
  ' "$1"
}

check() {
  local shell=$1 readme=$2
  local dir="$work/$shell-${readme%.md}"
  mkdir -p "$dir"
  extract_env_block "$root/$readme" > "$dir/setup.sh"
  [ -s "$dir/setup.sh" ] || { echo "$readme: no .env snippet found" >&2; return 1; }
  (cd "$dir" && "$shell" setup.sh) || { echo "$readme in $shell: snippet failed" >&2; return 1; }

  env_file="$dir/.env"
  [ -f "$env_file" ] || { echo "$readme in $shell: no .env produced" >&2; return 1; }
  [ "$(wc -l < "$env_file" | tr -d ' ')" -eq 6 ] || {
    echo "$readme in $shell: .env does not have six lines" >&2; return 1
  }

  uid=$(sed -n 's/^AIRFLOW_UID=//p' "$env_file")
  [ "$uid" = "$(id -u)" ] || {
    echo "$readme in $shell: AIRFLOW_UID is '$uid', expected $(id -u)" >&2; return 1
  }

  fernet=$(sed -n 's/^FERNET_KEY=//p' "$env_file")
  [ "${#fernet}" -eq 44 ] || {
    echo "$readme in $shell: FERNET_KEY is not 44 characters" >&2; return 1
  }
  case "$fernet" in
    *[!A-Za-z0-9_=-]*) echo "$readme in $shell: FERNET_KEY is not urlsafe base64" >&2; return 1 ;;
  esac

  jwt=$(sed -n 's/^AIRFLOW__API_AUTH__JWT_SECRET=//p' "$env_file")
  [ "${#jwt}" -eq 64 ] || {
    echo "$readme in $shell: AIRFLOW__API_AUTH__JWT_SECRET is not 64 characters" >&2; return 1
  }
  case "$jwt" in
    *[!0-9a-f]*) echo "$readme in $shell: AIRFLOW__API_AUTH__JWT_SECRET is not hex" >&2; return 1 ;;
  esac

  if ! grep -qx 'AIRFLOW__CORE__LOAD_EXAMPLES=false' "$env_file" ||
    ! grep -qx '_AIRFLOW_WWW_USER_USERNAME=airflow' "$env_file" ||
    ! grep -qx '_AIRFLOW_WWW_USER_PASSWORD=airflow' "$env_file"; then
    echo "$readme in $shell: unexpected .env keys" >&2
    return 1
  fi

  echo "ok: $readme in $shell"
}

for shell in bash zsh fish; do
  command -v "$shell" >/dev/null || { echo "missing shell: $shell" >&2; exit 1; }
done

for readme in README.md README.pt-BR.md; do
  for shell in bash zsh fish; do
    check "$shell" "$readme"
  done
done
