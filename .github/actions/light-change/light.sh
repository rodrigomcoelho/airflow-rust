#!/usr/bin/env bash
# Print `true` when the heavy jobs of $WORKFLOW can be skipped for this pull request, else `false`.
set -euo pipefail

# Files that no crate compiles and no job reads. Harness data files (json, toml...) are not here:
# some crates embed them. ALSO_LIGHT adds the files that only the calling workflow never reads.
LIGHT='^(docs/|[^/]+\.md$|harness/.*\.(sh|py|sql)$)'

only_light_files() { # <commit> <commit>
  local files file
  # --no-renames: a source file moved into docs/ must still show as a deleted source file.
  files=$(git diff --no-renames --name-only "$1" "$2") || return 1
  while IFS= read -r file; do
    [ -n "$file" ] || continue
    [ -n "${ALSO_LIGHT:-}" ] && [[ $file =~ $ALSO_LIGHT ]] && continue
    # The UI suite: its scripts are what the image workflow runs.
    [[ $file == harness/ui-parity/* ]] && return 1
    [[ $file =~ $LIGHT ]] || return 1
  done <<< "$files"
}

# The last head of this branch on which the workflow passed. Not simply the previous head: its run
# may have failed, or have been cancelled by the next push.
last_green() {
  gh api --method GET "repos/$GITHUB_REPOSITORY/actions/workflows/$WORKFLOW/runs" \
    -f event=pull_request -f status=success -f branch="$BRANCH" -f per_page=1 \
    -q '.workflow_runs[0].head_sha // empty'
}

main() {
  local green
  git fetch -q --depth=2 origin "$GITHUB_SHA"
  if only_light_files "$GITHUB_SHA^1" "$GITHUB_SHA"; then
    echo true
    return
  fi
  green=$(last_green)
  if [ -n "$green" ] && git fetch -q --depth=1 origin "$green" &&
    only_light_files "$green" "$GITHUB_SHA^2"; then
    echo "same code as $green, on which $WORKFLOW passed" >&2
    echo true
    return
  fi
  echo false
}

if [ "${BASH_SOURCE[0]}" = "$0" ]; then main; fi
