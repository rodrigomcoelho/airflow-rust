#!/usr/bin/env bash
# Checks the artifact choice of the wait step against saved API answers: which copies of
# build-ui and build-server-amd64 belong to the current attempt.
set -euo pipefail
cd "$(dirname "$0")"
# shellcheck source=artifacts.sh
source ./artifacts.sh

PREFIX=build
fail=0

# expect <label> <missing> <ui-id> <server-id>
expect() {
  local label=$1 want_missing=$2 want_ui=$3 want_server=$4 got_missing got_ui got_server
  got_missing=$(missing build-ui build-server-amd64)
  got_ui=$(pick_id build-ui)
  got_server=$(pick_id build-server-amd64)
  if [ "$got_missing" != "$want_missing" ] || [ "$got_ui" != "$want_ui" ] ||
    [ "$got_server" != "$want_server" ]; then
    echo "FAIL $label: missing='$got_missing' ui='$got_ui' server='$got_server', want" \
      "missing='$want_missing' ui='$want_ui' server='$want_server'"
    fail=1
  else
    echo "ok   $label"
  fi
}

# First attempt: both build jobs and their artifacts are new.
started=2026-12-08T15:36:02Z
jobs='Build the UI bundle|2026-12-08T15:36:10Z
Build the server binaries (linux/amd64)|2026-12-08T15:36:12Z'
artifacts='101|2026-12-08T15:45:00Z|build-ui
102|2026-12-08T15:50:00Z|build-server-amd64'
expect "first attempt" "" 101 102

# Attempt 2 with both build jobs rerun: the new copies win over the kept ones.
started=2026-12-08T16:00:00Z
jobs='Build the UI bundle|2026-12-08T16:00:10Z
Build the server binaries (linux/amd64)|2026-12-08T16:00:12Z'
artifacts='101|2026-12-08T15:45:00Z|build-ui
102|2026-12-08T15:50:00Z|build-server-amd64
201|2026-12-08T16:10:00Z|build-ui
202|2026-12-08T16:15:00Z|build-server-amd64'
expect "all rebuilt" "" 201 202

# Attempt 2 with only the UI job rerun: the server artifact of attempt 1 is still the one.
started=2026-12-08T16:00:00Z
jobs='Build the UI bundle|2026-12-08T16:00:10Z
Build the server binaries (linux/amd64)|2026-12-08T15:36:12Z'
artifacts='101|2026-12-08T15:45:00Z|build-ui
102|2026-12-08T15:50:00Z|build-server-amd64
201|2026-12-08T16:10:00Z|build-ui'
expect "only UI rebuilt" "" 201 102

# Attempt 2 with only the server job rerun; the kept UI job is not even listed.
started=2026-12-08T16:00:00Z
jobs='Build the server binaries (linux/amd64)|2026-12-08T16:00:12Z'
artifacts='101|2026-12-08T15:45:00Z|build-ui
102|2026-12-08T15:50:00Z|build-server-amd64
202|2026-12-08T16:15:00Z|build-server-amd64'
expect "only server rebuilt" "" 101 202

# Attempt 2 with no build job rerun (only the test jobs): both artifacts are kept.
started=2026-12-08T16:00:00Z
jobs=''
artifacts='101|2026-12-08T15:45:00Z|build-ui
102|2026-12-08T15:50:00Z|build-server-amd64'
expect "none rebuilt" "" 101 102

# Attempt 2 with only the UI job rerun and no server artifact at all: name only the server.
started=2026-12-08T16:00:00Z
jobs='Build the UI bundle|2026-12-08T16:00:10Z'
artifacts='201|2026-12-08T16:10:00Z|build-ui'
expect "only the server missing" " build-server-amd64" 201 ""

exit $fail
