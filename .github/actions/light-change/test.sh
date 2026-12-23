#!/usr/bin/env bash
# The decision of light.sh, in a scratch repository with a fake `gh`.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
unset ALSO_LIGHT # the lint job sets it
git() { command git -c user.name=test -c user.email=test@example.com -c init.defaultBranch=main "$@"; }

git init -q --bare "$work/origin.git"
git -C "$work/origin.git" config uploadpack.allowAnySHA1InWant true
git init -q "$work/repo"
cd "$work/repo"
git remote add origin "$work/origin.git"
mkdir -p crates docs harness/x harness/ui-parity bin
echo 1 > crates/a.rs
git add . && git commit -qm base && base=$(git rev-parse HEAD)

mkdir "$work/bin"
# shellcheck disable=SC2016 # expanded by the fake itself
printf '#!/bin/sh\necho "$GREEN"\n' > "$work/bin/gh"
chmod +x "$work/bin/gh"

change() { # <file>: a new commit on the current head
  mkdir -p "$(dirname "$1")" && echo "$RANDOM$RANDOM" >> "$1"
  git add . && git commit -qm "$1" && git rev-parse HEAD
}
expect() { # <light> <green head or empty> <head> <case>
  local merge got
  merge=$(git commit-tree "$3^{tree}" -p "$base" -p "$3" -m merge)
  git push -q -f origin "$merge:refs/pull/1/merge" "$3:refs/heads/pr"
  got=$(PATH="$work/bin:$PATH" GREEN="$2" GITHUB_SHA="$merge" GITHUB_REPOSITORY=o/r \
    WORKFLOW=lint.yml BRANCH=pr bash "$here/light.sh" 2>/dev/null)
  [ "$got" = "$1" ] || { echo "$4: expected $1, got $got" >&2; exit 1; }
}

docs=$(change docs/a.md)
expect true "" "$docs" "a pull request with documentation only"
script=$(change harness/x/run.sh)
expect true "" "$script" "a harness script"
code=$(change crates/a.rs)
expect false "" "$code" "code that never passed"
after=$(change docs/a.md)
expect true "$code" "$after" "documentation after a green head"
expect false "" "$after" "documentation after a head that did not pass"
expect false "$script" "$after" "code since the last green head"
expect false "$after" "$(change harness/x/data.json)" "a harness data file"
ui=$(git rev-parse HEAD)
expect false "$ui" "$(change harness/ui-parity/run.sh)" "the UI suite"
# The lint workflow's own list.
ALSO_LIGHT=$(sed -n 's/^  ALSO_LIGHT: //p' "$here/../../workflows/lint.yml")
[ -n "$ALSO_LIGHT" ] || { echo "no ALSO_LIGHT in lint.yml" >&2; exit 1; }
for file in dags/a.py docker-compose.yaml compose.build.yaml Dockerfile harness/ui-parity/a.json; do
  green=$(git rev-parse HEAD)
  head=$(change "$file")
  expect false "$green" "$head" "$file for the image"
  export ALSO_LIGHT
  expect true "$green" "$head" "$file for lint"
  export -n ALSO_LIGHT
done
export ALSO_LIGHT
for file in scripts/a.py harness/x/data.json crates/compose.yaml Cargo.lock .github/workflows/a.yml; do
  green=$(git rev-parse HEAD)
  expect false "$green" "$(change "$file")" "$file for lint"
done
moved=$(git rev-parse HEAD)
git mv crates/a.rs docs/a.rs && git commit -qm move
expect false "$moved" "$(git rev-parse HEAD)" "a source file moved into docs"
echo "light-change: ok"
