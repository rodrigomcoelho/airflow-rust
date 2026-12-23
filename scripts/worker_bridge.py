"""Long-lived bridge for one native worker slot: one workload per length-prefixed frame.

Each request frame is a 4-byte big-endian length followed by the UTF-8 JSON workload; replies on
stdout use the same framing (`{"ready": true}` after imports, then `{"ok": true, "exit_code": n}`
or `{"ok": false, "error": ...}`). Mirrors `celery_executor_utils.py:239-275` (validate the
`ExecutorWorkload`, call `BaseExecutor.run_workload`) without Celery.

Only Airflow is imported here; `run_workload` forks/spawns the task runner that loads the user
Dag, so user modules never run in this interpreter. The bridge is recycled by the worker after a
configured number of workloads, a failed workload, a crash or a timeout.
"""

import json
import os
import signal
import struct
import sys
import traceback

# stdout carries only protocol frames. Keep the original stdout fd for replies and send logging,
# prints and C-level stdout from the bridge to stderr, so structured logs cannot corrupt a frame.
_PROTOCOL_FD = os.dup(sys.stdout.fileno())
os.dup2(sys.stderr.fileno(), sys.stdout.fileno())
sys.stdout = sys.stderr

from pydantic import TypeAdapter  # noqa: E402

from airflow.executors.base_executor import BaseExecutor  # noqa: E402
from airflow.executors.workloads import ExecutorWorkload  # noqa: E402

_HEADER = struct.Struct(">I")
_MAX_FRAME = 64 * 1024 * 1024


def _read_exact(stream, size):
    chunks = []
    remaining = size
    while remaining:
        chunk = stream.read(remaining)
        if not chunk:
            return None
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def _read_frame(stream):
    header = _read_exact(stream, _HEADER.size)
    if header is None:
        return None
    (size,) = _HEADER.unpack(header)
    if size > _MAX_FRAME:
        raise ValueError(f"workload frame is too large: {size} bytes")
    return _read_exact(stream, size)


def _write_frame(stream, payload):
    body = json.dumps(payload, separators=(",", ":")).encode()
    stream.write(_HEADER.pack(len(body)))
    stream.write(body)
    stream.flush()


def main() -> int:
    # The worker owns shutdown: a terminal Ctrl-C reaches this process through the foreground
    # group, and a KeyboardInterrupt here would abort the task it is supervising.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    protocol = os.fdopen(_PROTOCOL_FD, "wb")
    _write_frame(protocol, {"ready": True})
    stdin = sys.stdin.buffer
    while True:
        body = _read_frame(stdin)
        if body is None:
            return 0
        try:
            workload = TypeAdapter(ExecutorWorkload).validate_json(body)
        except Exception:
            traceback.print_exc()
            _write_frame(protocol, {"ok": False, "error": "invalid workload"})
            return 1
        try:
            exit_code = BaseExecutor.run_workload(workload)
        except BaseException:
            traceback.print_exc()
            _write_frame(protocol, {"ok": False, "error": "run_workload failed"})
            return 1
        exit_code = int(exit_code or 0)
        _write_frame(protocol, {"ok": True, "exit_code": exit_code})
        if exit_code:
            return exit_code


if __name__ == "__main__":
    sys.exit(main())
