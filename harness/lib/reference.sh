# Sourced from the repository root. Guards against a comparison where 3.4.1 did the Rust side's
# work and the run passed anyway.

# The Rust api-server proxies the routes it does not serve to the 3.4.1 api-server: call
# assert_native after the last request, with the requests documented as proxied.
RUST_FALLBACK_LOG="$(mktemp)"
export RUST_FALLBACK_LOG

assert_native() {
  _proxied="$(cat "$RUST_FALLBACK_LOG")"
  [ "$#" = 0 ] || _proxied="$(grep -vxF "$(printf '%s\n' "$@")" "$RUST_FALLBACK_LOG" || true)"
  [ -z "$_proxied" ] && return 0
  echo "the 3.4.1 api-server answered these requests of the Rust side:" >&2
  printf '%s\n' "$_proxied" | sort | uniq -c >&2
  exit 1
}

# The Rust front door runs `compose up -d`, which restarts stopped services: stop them after it
# is healthy, and assert on both ends of the section. One-off `compose run` containers (the Rust
# dag-processor's parse child) do not count.
assert_stopped() {
  for _service; do
    _running="$(docker ps -q --filter label=com.docker.compose.project=airflow-original \
      --filter "label=com.docker.compose.service=$_service" \
      --filter label=com.docker.compose.oneoff=False)"
    if [ -n "$_running" ]; then
      echo "the reference $_service is running during the Rust section" >&2
      exit 1
    fi
  done
}
