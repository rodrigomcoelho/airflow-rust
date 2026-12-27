#!/usr/bin/env bash
# `airflow db shell`: runs both CLIs with a fake `psql` on PATH (the reference's
# `execute_interactive` needs a pty, so both commands run under one) and compares the PostgreSQL
# environment they pass.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

MODE="${1:-original}"
TMP=/tmp/airflow-cli-db-shell
rm -rf "$TMP"
mkdir -p "$TMP"
HOST_TMP="$PWD/config/cli-db-shell-tmp"
rm -rf "$HOST_TMP"
mkdir -p "$HOST_TMP/bin"
chmod 755 "$HOST_TMP" "$HOST_TMP/bin"
trap 'rm -rf "$HOST_TMP"' EXIT
cat > "$HOST_TMP/bin/psql" <<'SH'
#!/bin/sh
printf 'psql host=%s port=%s user=%s password=%s database=%s\n' \
  "$PGHOST" "$PGPORT" "$PGUSER" "$PGPASSWORD" "$PGDATABASE"
# 3.4.1 `execute_interactive` drops what it has not read when the child exits.
sleep 1
SH
chmod 755 "$HOST_TMP/bin/psql"

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
ORIG_DSN='postgresql+psycopg://airflow:secret@postgres/airflow_shell_probe'
RUST_DSN='postgresql+psycopg://airflow:secret@localhost:15432/airflow_shell_probe'
FALLBACK="$TMP/fallback.log"
: > "$FALLBACK"

run_pty() {
python3 - "$@" <<'PY'
import os, pty, sys
pid, fd = pty.fork()
if pid == 0:
    os.execvp(sys.argv[1], sys.argv[1:])
out = bytearray()
while True:
    try:
        data = os.read(fd, 4096)
    except OSError:
        break
    if not data:
        break
    out.extend(data)
_, status = os.waitpid(pid, 0)
os.write(1, bytes(out))
os._exit(os.waitstatus_to_exitcode(status))
PY
}

set +e
if [ "$MODE" = "--rust" ]; then
  PATH="$HOST_TMP/bin:$PATH" AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="$RUST_DSN" \
    RUST_FALLBACK_LOG="$FALLBACK" run_pty sh scripts/run-rust-cli.sh db shell \
    > "$TMP/out.raw" 2> "$TMP/err.raw"
else
  run_pty $COMPOSE exec \
    -e "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=$ORIG_DSN" \
    -e "PATH=/opt/airflow/config/cli-db-shell-tmp/bin:/home/airflow/.local/bin:/usr/local/bin:/usr/bin:/bin" \
    airflow-apiserver airflow db shell > "$TMP/out.raw" 2> "$TMP/err.raw"
fi
status=$?
set -e

strip_logs() {
  python3 - "$1" <<'PY'
import re, sys
data = open(sys.argv[1], "rb").read()
data = re.sub(rb"\x1b\[[0-9;]*m", b"", data).replace(b"\r", b"")
data = re.sub(rb"(?m)^\d{4}-\d{2}-\d{2}T[\d:.]+Z \[[^\n]*\n(?:\(Background on this error[^\n]*\n)?", b"", data)
open(sys.argv[1], "wb").write(data)
PY
}
strip_logs "$TMP/out.raw"
strip_logs "$TMP/err.raw"
sed -E 's#@(postgres|localhost:15432)/#@<dbhost>/#g; s#host=(postgres|localhost) port=(5432|15432)#host=<dbhost> port=<dbport>#g' \
  "$TMP/out.raw" > "$TMP/out"
sed -E 's#@(postgres|localhost:15432)/#@<dbhost>/#g; s#host=(postgres|localhost) port=(5432|15432)#host=<dbhost> port=<dbport>#g' \
  "$TMP/err.raw" > "$TMP/err"

if [ "$MODE" = "--rust" ] && [ -s "$FALLBACK" ]; then
  echo "db shell fell back to the Python CLI:" >&2
  cat "$FALLBACK" >&2
  exit 1
fi
echo "exit=$status"
echo '--- stdout'
cat "$TMP/out"
echo '--- stderr'
cat "$TMP/err"
