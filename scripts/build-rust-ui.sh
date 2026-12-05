#!/usr/bin/env bash
# Build the Dioxus client and publish it under /static/rust-ui/.
#
# The Dioxus CLI emits root-relative asset URLs (`/./assets/...`). Airflow already owns `/assets`
# for the Assets page, so the index rewrites them to the Rust UI namespace decided in ADR-110:
# `/static/rust-ui/`. Run from anywhere; the output goes to
# `${CARGO_TARGET_DIR:-target}/dx/airflow-ui/release/web/public`.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
case "$TARGET" in
  /*) ;;
  *) TARGET="$PWD/$TARGET" ;;
esac
export CARGO_TARGET_DIR="$TARGET"
PUBLIC="$TARGET/dx/airflow-ui/release/web/public"

cd "$ROOT/crates/airflow-ui"
dx build --release --platform web

[ -f "$PUBLIC/index.html" ] || {
  echo "airflow-ui: dx did not write $PUBLIC/index.html" >&2
  exit 1
}

# Both quote styles appear across dx versions; rewrite only the root-relative prefix. dx emits
# `/./assets/...` (empty base path) and older versions `/assets/...`.
sed -i.bak \
  -e 's#"/\./#"/static/rust-ui/#g' -e "s#'/\./#'/static/rust-ui/#g" \
  -e 's#"/assets/#"/static/rust-ui/assets/#g' -e "s#'/assets/#'/static/rust-ui/assets/#g" \
  "$PUBLIC/index.html"
rm -f "$PUBLIC/index.html.bak"

if grep -qE '"(/\./|/assets/)' "$PUBLIC/index.html"; then
  echo "airflow-ui: the index still points at a root asset path:" >&2
  grep -nE '"(/\./|/assets/)' "$PUBLIC/index.html" >&2
  exit 1
fi
grep -q '/static/rust-ui/' "$PUBLIC/index.html" || {
  echo "airflow-ui: the index has no /static/rust-ui/ asset" >&2
  exit 1
}

echo "rust UI assets: $PUBLIC"
