# Sourced from the repository root by the harness scripts.
#
# kill_own <pattern>: `pkill -f <pattern>`, limited to processes whose working directory is this
# checkout, so harness runs in other worktrees on the same machine keep their servers.
# _own_descendant <pid>: is the process a descendant of this shell? /proc/<pid>/stat and
# ps -o ppid are readable without ptrace access, unlike /proc/<pid>/cwd.
_own_descendant() {
  _desc_pid="$1"
  for _ in $(seq 1 20); do
    _desc_ppid="$(ps -o ppid= -p "$_desc_pid" 2>/dev/null | tr -d ' ')"
    [ -n "$_desc_ppid" ] || return 1
    [ "$_desc_ppid" = "$$" ] && return 0
    [ "$_desc_pid" = "$_desc_ppid" ] && return 1
    _desc_pid="$_desc_ppid"
  done
  return 1
}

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
    # /proc/<pid>/cwd is unreadable on Linux when Yama's ptrace_scope=1 (the reader is not an
    # ancestor); a process this harness started descends from it, so use the parent chain then.
    if [ "$_own_cwd" = "$_own_root" ] || { [ -z "$_own_cwd" ] && _own_descendant "$_own_pid"; }; then
      kill "$_own_pid" 2>/dev/null || true
    fi
  done
  return 0
}
