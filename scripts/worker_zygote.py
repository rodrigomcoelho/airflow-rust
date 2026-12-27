"""Shared warm zygote for the Rust worker supervisor (W2).

Imports the Airflow task runtime once (never user Dag code) and forks one task-runner child
per request, copy-on-write. The child connects four Unix sockets created by the Rust supervisor
(requests/stdin, stdout, stderr, structured logs) and runs Airflow's own `_fork_main` +
`task_runner.main`; the parent waits for children and reports their exit codes back to Rust.
On macOS it uses `posix_spawn` + exec like Airflow's supervisor because bare fork is unsafe
there. Exits after an idle timeout or after the configured fork cap once children finish; on
stdin EOF it terminates any active child process groups so a crashed worker leaves no orphans.
"""

import gc
import importlib
import json
import os
import select
import signal
import socket
import struct
import sys
import time
import traceback


def _make_process_nondumpable():
    if sys.platform != "linux":
        return
    try:
        import ctypes

        libc = ctypes.CDLL(None, use_errno=True)
        rc = libc.prctl(4, 0, 0, 0, 0)  # PR_SET_DUMPABLE = 4
        if rc != 0:
            raise OSError(ctypes.get_errno(), "prctl(PR_SET_DUMPABLE, 0)")
    except Exception:
        traceback.print_exc()


_make_process_nondumpable()

# stdout carries only the JSON-line protocol; all prints/logging go to stderr.
_PROTOCOL_FD = os.dup(sys.stdout.fileno())
os.dup2(sys.stderr.fileno(), sys.stdout.fileno())
sys.stdout = sys.stderr

import airflow.sdk.execution_time.task_runner as task_runner  # noqa: E402
import airflow.sdk.execution_time.supervisor as supervisor_module  # noqa: E402
from airflow.sdk.api.client import get_hostname, getuser  # noqa: E402
from airflow.sdk.execution_time.supervisor import _fork_main  # noqa: E402

_IDLE_SECS = float(os.environ.get("RUST_WORKER_ZYGOTE_IDLE_SECS") or 60.0)
_MAX_FORKS = int(os.environ.get("RUST_WORKER_ZYGOTE_MAX_FORKS") or 0)
_DARWIN = sys.platform == "darwin"


def _preimport():
    """Pay once, before any fork, for the Airflow modules that every task parse imports.

    `task_runner.parse` imports this before it loads the Dag file. Airflow only: providers,
    plugins and user libraries stay per task (they may start threads or seed random state).
    """
    try:
        importlib.import_module("airflow.dag_processing.dagbag")
    except Exception:
        traceback.print_exc()  # each task then imports it itself, as before
    gc.freeze()  # keep the children's collector from touching the shared pages


if not _DARWIN:  # macOS execs a fresh interpreter per task: nothing would be shared
    _preimport()

# macOS cannot use bare fork, so posix_spawn starts a fresh interpreter. It must connect the four
# task sockets in that child (not in the zygote) so SO_PEERCRED/LOCAL_PEERPID matches the pid the
# supervisor was told to expect.
_EXEC_CHILD_BOOTSTRAP = """\
import json, os, socket
endpoints = json.loads(os.environ.pop("_W2_TASK_CHANNELS"))
socks = []
for path in endpoints:
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.connect(path)
    socks.append(sock)
for target, sock in enumerate(socks):
    fd = sock.fileno()
    os.dup2(fd, target)
    if fd != target:
        os.close(fd)
    sock.detach()
socks.clear()
from airflow.sdk.execution_time.supervisor import _child_exec_main
_child_exec_main()
"""


def _emit(payload):
    data = (json.dumps(payload, separators=(",", ":")) + "\n").encode()
    view = memoryview(data)
    while view:
        written = os.write(_PROTOCOL_FD, view)
        view = view[written:]


def _connect(path):
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.connect(path)
    return sock


def _tcp_hosts():
    hosts = ["host.docker.internal"]
    try:
        with open("/proc/net/route", encoding="ascii") as route:
            next(route, None)
            for line in route:
                fields = line.split()
                if len(fields) > 2 and fields[1] == "00000000" and fields[2] != "00000000":
                    hosts.append(socket.inet_ntoa(struct.pack("<L", int(fields[2], 16))))
                    break
    except Exception:
        pass
    hosts.append("172.17.0.1")
    return hosts


def _channel_sockets(transport, endpoints):
    if transport != "tcp":
        return [_connect(path) for path in endpoints]
    ports = [int(port) for port in endpoints]
    last_error = None
    for host in _tcp_hosts():
        sockets = []
        try:
            for port in ports:
                sockets.append(socket.create_connection((host, port), timeout=15))
            return sockets
        except OSError as exc:
            last_error = exc
            for sock in sockets:
                try:
                    sock.close()
                except OSError:
                    pass
    raise last_error or RuntimeError("no reachable host for the task channels")


def _close_fd(fd):
    try:
        os.close(fd)
    except OSError:
        pass


def _kill_active(active):
    for pid in list(active):
        try:
            os.killpg(pid, signal.SIGTERM)
        except OSError:
            pass
    deadline = time.monotonic() + 1.0
    while active and time.monotonic() < deadline:
        _reap_into(active)
        if active:
            time.sleep(0.05)
    for pid in list(active):
        try:
            os.killpg(pid, signal.SIGKILL)
        except OSError:
            pass
    time.sleep(0.05)
    _reap_into(active)


def _reap_into(active):
    while True:
        try:
            pid, status = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            return
        if pid == 0:
            return
        active.discard(pid)
        if os.WIFSIGNALED(status):
            code = -os.WTERMSIG(status)
        else:
            code = os.WEXITSTATUS(status)
        _emit({"exit": pid, "code": code})


def _fork_child(token, request, wake_r, wake_w, active, forks):
    transport = request.get("transport", "unix")
    endpoints = request.get("endpoints") or [
        request.get("requests"),
        request.get("stdout"),
        request.get("stderr"),
        request.get("logs"),
    ]
    if _DARWIN:
        env = dict(
            os.environ,
            _AIRFLOW_CHILD_TARGET="airflow.sdk.execution_time.supervisor:_subprocess_main",
            _W2_TASK_CHANNELS=json.dumps(endpoints),
        )
        pid = os.posix_spawn(
            sys.executable,
            [sys.executable, "-c", _EXEC_CHILD_BOOTSTRAP],
            env,
            setpgroup=0,
        )
    else:
        pid = os.fork()
        if pid == 0:
            try:
                signal.signal(signal.SIGCHLD, signal.SIG_DFL)
                req_sock, out_sock, err_sock, log_sock = _channel_sockets(
                    transport, endpoints
                )
                try:
                    os.setpgid(0, 0)
                except OSError:
                    pass
                _close_fd(_PROTOCOL_FD)
                _close_fd(wake_r)
                _close_fd(wake_w)
                log_fd = log_sock.detach()
                _fork_main(req_sock, out_sock, err_sock, log_fd, task_runner.main)
            except BaseException:
                traceback.print_exc()
            os._exit(125)
        try:
            os.setpgid(pid, pid)
        except OSError:
            pass
    active.add(pid)
    forks += 1
    _emit({"ok": True, "token": token, "pid": pid})
    return forks


def main():
    # Keep the zygote out of the terminal's foreground group: Ctrl-C (SIGINT to the group) must
    # reach the Rust worker's warm-shutdown handler, not kill the runtime under running tasks.
    try:
        os.setpgid(0, 0)
    except OSError:
        pass
    wake_r, wake_w = os.pipe()
    os.set_blocking(wake_r, False)
    os.set_blocking(wake_w, False)

    def _wake(signum, frame):
        try:
            os.write(wake_w, b"x")
        except OSError:
            pass

    signal.signal(signal.SIGCHLD, _wake)
    active = set()
    forks = 0
    hostname = get_hostname()
    unixname = getuser()
    last_activity = time.monotonic()
    buffer = bytearray()
    _emit({"ready": True, "hostname": hostname, "unixname": unixname})

    while True:
        _reap_into(active)
        if _MAX_FORKS > 0 and forks >= _MAX_FORKS and not active:
            break
        if not active and time.monotonic() - last_activity >= _IDLE_SECS:
            break
        timeout = 1.0 if active else max(0.05, _IDLE_SECS - (time.monotonic() - last_activity))
        try:
            readable, _, _ = select.select([0, wake_r], [], [], timeout)
        except InterruptedError:
            continue
        if wake_r in readable:
            try:
                os.read(wake_r, 4096)
            except OSError:
                pass
            _reap_into(active)
            continue
        if 0 in readable:
            try:
                chunk = os.read(0, 65536)
            except OSError:
                chunk = b""
            if not chunk:
                _kill_active(active)
                break
            buffer.extend(chunk)
            while b"\n" in buffer:
                line, _, rest = buffer.partition(b"\n")
                buffer = bytearray(rest)
                if not line.strip():
                    continue
                last_activity = time.monotonic()
                try:
                    request = json.loads(line)
                except Exception as exc:
                    _emit({"ok": False, "token": None, "error": f"invalid zygote request: {exc}"})
                    continue
                token = request.get("token")
                if request.get("cmd") == "kill":
                    try:
                        os.killpg(int(request.get("pid")), int(request.get("signal")))
                    except OSError:
                        pass
                    continue
                if request.get("cmd") != "fork":
                    _emit({"ok": False, "token": token, "error": "unsupported zygote command"})
                    continue
                try:
                    forks = _fork_child(token, request, wake_r, wake_w, active, forks)
                except Exception as exc:
                    traceback.print_exc()
                    _emit({"ok": False, "token": token, "error": str(exc)})
        _reap_into(active)
        if _MAX_FORKS > 0 and forks >= _MAX_FORKS and not active:
            break
        if not active and time.monotonic() - last_activity >= _IDLE_SECS:
            break

    _close_fd(wake_r)
    _close_fd(wake_w)
    _close_fd(_PROTOCOL_FD)


if __name__ == "__main__":
    try:
        main()
    finally:
        sys.stdout.flush()
        sys.stderr.flush()
        os._exit(0)
