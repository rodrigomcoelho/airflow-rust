# Sourced from the repository root by the harness scripts.
#
# kill_own <pattern>: `pkill -f <pattern>`, limited to processes whose working directory is this
# checkout, so harness runs in other worktrees on the same machine keep their servers.
kill_own() {
  _own_root="$(pwd -P || true)"
  for _own_pid in $(pgrep -f "$1"); do
    # The calling script, or the shell that started it, may carry the pattern in its command line.
    if [ "$_own_pid" = "$$" ] || [ "$_own_pid" = "$PPID" ]; then
      continue
    fi
    if [ -e "/proc/$_own_pid/cwd" ]; then
      _own_cwd="$(readlink "/proc/$_own_pid/cwd" 2>/dev/null || true)"
    else
      _own_cwd="$(lsof -a -p "$_own_pid" -d cwd -Fn 2>/dev/null | sed -n 's/^n//p' || true)"
    fi
    if [ "$_own_cwd" = "$_own_root" ]; then
      kill "$_own_pid" 2>/dev/null || true
    fi
  done
  return 0
}
