import importlib
import os
import sys
import threading
import time


def _load():
    sys.path.insert(0, "scripts")
    os.environ["RUST_TRIGGERER_LOG_QUEUE_BYTES_LIMIT"] = "100"
    os.environ["RUST_TRIGGERER_LOG_PER_TRIGGER_BYTES_LIMIT"] = "80"
    import triggerer_runner as m

    return importlib.reload(m)


def test_backpressure_blocks_instead_of_dropping():
    m = _load()
    router = m.TriggerLogRouter.__new__(m.TriggerLogRouter)
    router.path = None
    router.lock = threading.Lock()
    router.send_lock = threading.Lock()
    router.local = threading.local()
    router.queue = m.queue.Queue()
    router.queued_bytes = 0
    router.pending_bytes = {}
    router.dropped = {}
    router.space = threading.Condition(router.lock)
    router.sock = None
    router.writer = object()  # present: do not fall back to stderr
    router.render_trigger = None

    m._current_trigger_id.set(1)
    for _ in range(5):
        router._enqueue(b"x" * 15)  # 75 bytes queued, no drain thread

    blocked = {"done": False, "started": False}

    def add_one_more():
        m._current_trigger_id.set(1)
        blocked["started"] = True
        router._enqueue(b"y" * 20)
        blocked["done"] = True

    t = threading.Thread(target=add_one_more)
    t.start()
    time.sleep(0.3)
    assert blocked["started"]
    assert not blocked["done"]

    with router.space:
        router.queued_bytes -= 30
        router.pending_bytes[1] -= 30
        router.space.notify_all()

    t.join(timeout=3)
    assert blocked["done"]
    assert router.dropped == {}


if __name__ == "__main__":
    test_backpressure_blocks_instead_of_dropping()
    print("ok")
