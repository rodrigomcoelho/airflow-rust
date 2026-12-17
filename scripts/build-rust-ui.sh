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
# `/./assets/...` (empty base path) and older versions `/assets/...`. The wasm URL is embedded in
# the generated JS as well, not only in index.html, so rewrite every JS bundle too.
rewrite() {
  sed -i.bak \
    -e 's#"/\./#"/static/rust-ui/#g' -e "s#'/\./#'/static/rust-ui/#g" \
    -e 's#"/assets/#"/static/rust-ui/assets/#g' -e "s#'/assets/#'/static/rust-ui/assets/#g" \
    "$1"
  rm -f "$1.bak"
}

rewrite "$PUBLIC/index.html"
find "$PUBLIC" -name '*.js' -type f -print0 | while IFS= read -r -d '' file; do
  rewrite "$file"
done

if grep -rIqE "(\"|')/(\./|assets/)" "$PUBLIC"; then
  echo "airflow-ui: the build still points at a root asset path:" >&2
  grep -rInE "(\"|')/(\./|assets/)" "$PUBLIC" | head -20 >&2
  exit 1
fi
grep -q '/static/rust-ui/' "$PUBLIC/index.html" || {
  echo "airflow-ui: the index has no /static/rust-ui/ asset" >&2
  exit 1
}

# `units::airflow_ui::MODULE_SCRIPT` rewrites this exact tag when `[api] base_url` has a path.
grep -q '<script type="module" async src="/static/rust-ui/' "$PUBLIC/index.html" || {
  echo "airflow-ui: dx changed the module script tag; update MODULE_SCRIPT in the front door" >&2
  exit 1
}

echo "rust UI assets: $PUBLIC"
