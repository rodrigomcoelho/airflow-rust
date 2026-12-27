# Sourced from the repository root. Guards against a comparison where 3.4.1 did the Rust side's
# work and the run passed anyway.

# The Rust api-server proxies the routes it does not serve to the 3.4.1 api-server: call
# assert_native after the last request.
RUST_FALLBACK_LOG="$(mktemp)"
export RUST_FALLBACK_LOG

assert_native() {
  [ -s "$RUST_FALLBACK_LOG" ] || return 0
  echo "the 3.4.1 api-server answered these requests of the Rust side:" >&2
  sort "$RUST_FALLBACK_LOG" | uniq -c >&2
  exit 1
}

# The Rust front door runs `compose up -d`, which restarts stopped services: stop them after it
# is healthy, and assert on both ends of the section. Needs $COMPOSE.
assert_stopped() {
  _running="$($COMPOSE ps --services --status running)"
  for _service; do
    if printf '%s\n' "$_running" | grep -qx "$_service"; then
      echo "the reference $_service is running during the Rust section" >&2
      exit 1
    fi
  done
}
