import importlib
import os
import sys


def _load():
    sys.path.insert(0, "scripts")
    os.environ["RUST_TRIGGERER_LOG_QUEUE_BYTES_LIMIT"] = "100"
    os.environ["RUST_TRIGGERER_LOG_PER_TRIGGER_BYTES_LIMIT"] = "50"
    import triggerer_runner as m

    return importlib.reload(m)


def test_per_trigger_byte_limit_drops_excess():
    m = _load()
    router = m.TriggerLogRouter(None)
    m._current_trigger_id.set(1)
    router._enqueue(b"123456789012345678901234567890")  # 30 bytes
    router._enqueue(b"123456789012345678901234567890")  # 60 > 50, dropped
    assert router.dropped.get(1) == 1
    assert router.pending_bytes.get(1) == 30


def test_total_byte_limit_drops_excess():
    m = _load()
    router = m.TriggerLogRouter(None)
    m._current_trigger_id.set(1)
    router._enqueue(b"123456789012345678901234567890")  # 30
    m._current_trigger_id.set(2)
    router._enqueue(b"123456789012345678901234567890")  # 30
    router._enqueue(b"12345678901234567890123456789012345678901234567890")  # 50, total 110 > 100
    assert router.dropped.get(2) == 1
    assert router.queued_bytes == 60
