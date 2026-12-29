#!/usr/bin/env bash
# Local scale benchmark: reference Apache Airflow 3.4.1 stack vs the Rust stack.
#
#   bash harness/bench/run.sh --dags 120
#
# The image build is a separate step: it is skipped when rust-airflow:bench already exists,
# forced with --build-only/--rebuild, and must not hold the stack lock. Measurement runs the two
# stacks sequentially in isolated compose projects and removes those projects and volumes at the
# end. The image tag is kept for reuse until --clean-image is passed (or removed manually).
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

for arg in "$@"; do
  if [ "$arg" = "--help" ] || [ "$arg" = "-h" ]; then
    exec python3 harness/bench/bench.py --help
  fi
done

rebuild=0
build_only=0
args=()
for arg in "$@"; do
  case "$arg" in
    --rebuild) rebuild=1 ;;
    --build-only) build_only=1 ;;
    *) args+=("$arg") ;;
  esac
done

# bench.py --build-only keeps an existing tag, so a rebuild has to drop it first.
if [ "$rebuild" = "1" ]; then
  docker image rm -f rust-airflow:bench >/dev/null 2>&1 || true
fi
if ! docker image inspect rust-airflow:bench >/dev/null 2>&1; then
  python3 harness/bench/bench.py --build-only
fi
if [ "$build_only" = "1" ]; then
  exit 0
fi
if [ "${#args[@]}" -gt 0 ]; then
  exec python3 harness/bench/bench.py "${args[@]}"
fi
exec python3 harness/bench/bench.py
