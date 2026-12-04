#!/usr/bin/env bash
# Run the quick start snippets from README.md and README.pt-BR.md in every supported shell.
# CI installs zsh and fish; locally, install fish and use the system zsh.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
token=test-token
mock_pid=

cleanup() {
  if [ -n "$mock_pid" ]; then
    kill "$mock_pid" 2>/dev/null || true
    wait "$mock_pid" 2>/dev/null || true
  fi
  rm -rf "$work"
}
trap cleanup EXIT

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

# Print every fenced block that uses .auth-header, in document order.
extract_auth_blocks() {
  awk '
    /^```/ {
      if (block) {
        if (found) { printf "%s", body }
        block = 0; body = ""; found = 0
      } else {
        block = 1
      }
      next
    }
    block {
      body = body $0 "\n"
      if ($0 ~ /@\.auth-header/) found = 1
    }
  ' "$1"
}

check_env() {
  local shell=$1 readme=$2
  local dir="$work/env-$shell-${readme%.md}"
  mkdir -p "$dir"
  extract_env_block "$root/$readme" > "$dir/setup.sh"
  [ -s "$dir/setup.sh" ] || { echo "$readme: no .env snippet found" >&2; return 1; }
  (cd "$dir" && "$shell" setup.sh) || { echo "$readme in $shell: .env snippet failed" >&2; return 1; }

  local env_file="$dir/.env"
  [ -f "$env_file" ] || { echo "$readme in $shell: no .env produced" >&2; return 1; }
  [ "$(wc -l < "$env_file" | tr -d ' ')" -eq 6 ] || {
    echo "$readme in $shell: .env does not have six lines" >&2; return 1
  }

  local uid
  uid=$(sed -n 's/^AIRFLOW_UID=//p' "$env_file")
  [ "$uid" = "$(id -u)" ] || {
    echo "$readme in $shell: AIRFLOW_UID is '$uid', expected $(id -u)" >&2; return 1
  }

  local fernet
  fernet=$(sed -n 's/^FERNET_KEY=//p' "$env_file")
  [ "${#fernet}" -eq 44 ] || {
    echo "$readme in $shell: FERNET_KEY is not 44 characters" >&2; return 1
  }
  case "$fernet" in
    *[!A-Za-z0-9_=-]*) echo "$readme in $shell: FERNET_KEY is not urlsafe base64" >&2; return 1 ;;
  esac

  local jwt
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

  echo "ok: $readme .env in $shell"
}

check_api() {
  local shell=$1 readme=$2
  local dir="$work/api-$shell-${readme%.md}"
  mkdir -p "$dir"
  extract_auth_blocks "$root/$readme" > "$dir/api.sh"
  [ -s "$dir/api.sh" ] || { echo "$readme: no .auth-header snippet found" >&2; return 1; }
  : > "$work/requests.log"
  (cd "$dir" && "$shell" api.sh >/dev/null) || {
    echo "$readme in $shell: API snippet failed" >&2; return 1
  }

  [ -f "$dir/.auth-header" ] || {
    echo "$readme in $shell: no .auth-header produced" >&2; return 1
  }
  [ "$(cat "$dir/.auth-header")" = "Authorization: Bearer $token" ] || {
    echo "$readme in $shell: .auth-header does not hold the bearer token" >&2; return 1
  }

  local expected requests
  expected=$(grep -c '@\.auth-header' "$dir/api.sh" || true)
  requests=$(wc -l < "$work/requests.log" | tr -d ' ')
  [ "$requests" -eq "$expected" ] || {
    echo "$readme in $shell: expected $expected authenticated requests, got $requests" >&2
    return 1
  }
  if grep -vqx "Bearer $token" "$work/requests.log"; then
    echo "$readme in $shell: a request had the wrong Authorization header" >&2; return 1
  fi

  echo "ok: $readme API in $shell"
}

# Mock the routes the snippets call and log the Authorization header of every request
# except the public health check and the token request.
cat > "$work/mock.py" <<'PY'
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import sys

log_path, token = sys.argv[1], sys.argv[2]


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, body=b"{}"):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)

    def record(self):
        with open(log_path, "a") as log:
            log.write(self.headers.get("Authorization", "") + "\n")

    def do_GET(self):
        if self.path == "/api/v2/monitor/health":
            return self.reply()
        self.record()
        self.reply()

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        if self.path == "/auth/token":
            return self.reply(json.dumps({"access_token": token}, separators=(",", ":")).encode())
        self.record()
        self.reply()

    def do_PATCH(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.record()
        self.reply()


HTTPServer(("127.0.0.1", 8080), Handler).serve_forever()
PY

for shell in bash zsh fish; do
  command -v "$shell" >/dev/null || { echo "missing shell: $shell" >&2; exit 1; }
done
command -v python3 >/dev/null || { echo "missing python3" >&2; exit 1; }

python3 "$work/mock.py" "$work/requests.log" "$token" &
mock_pid=$!
tries=0
until curl -fs -o /dev/null http://127.0.0.1:8080/api/v2/monitor/health; do
  tries=$((tries + 1))
  [ "$tries" -lt 50 ] || { echo "mock server did not start on port 8080" >&2; exit 1; }
  sleep 0.1
done

for readme in README.md README.pt-BR.md; do
  for shell in bash zsh fish; do
    check_env "$shell" "$readme"
    check_api "$shell" "$readme"
  done
done
