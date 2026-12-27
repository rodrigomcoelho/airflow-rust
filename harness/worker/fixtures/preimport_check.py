"""State of the worker zygote before its first fork: one thread, no connection, Airflow only."""

import gc
import importlib.util
import os
import sys
import threading

import airflow.sdk.api.client  # noqa: F401
import airflow.sdk.execution_time.supervisor  # noqa: F401
import airflow.sdk.execution_time.task_runner  # noqa: F401
from airflow import plugins_manager, settings
from airflow.listeners.listener import get_listener_manager

# Third-party packages Airflow itself brings in with its models and serialization.
ALLOWED = set(
    "airflow babel cachetools cron_descriptor croniter dill jinja2 packaging pydantic pytz"
    " sqlalchemy tabulate wcwidth".split()
)

before = set(sys.modules)
spec = importlib.util.spec_from_file_location("worker_zygote", sys.argv[1])
spec.loader.exec_module(importlib.util.module_from_spec(spec))
new = set(sys.modules) - before

assert "airflow.models.dagrun" in new, "the pre-import did not run"
assert gc.get_freeze_count() > 0, "gc.freeze was not called"
foreign = sorted(
    m
    for m in new
    if m.startswith("airflow.providers.")
    or m.split(".")[0] not in ALLOWED | sys.stdlib_module_names | {"__mp_main__", "worker_zygote"}
)
assert not foreign, f"non-Airflow modules imported before the fork: {foreign}"
threads = len(os.listdir("/proc/self/task"))
assert threads == 1 and threading.active_count() == 1, f"threads before the fork: {threads}"
links = []
for fd in os.listdir("/proc/self/fd"):
    try:
        links.append(os.readlink(f"/proc/self/fd/{fd}"))
    except OSError:
        pass
assert not [x for x in links if x.startswith("socket:")], f"sockets before the fork: {links}"
assert settings.engine is None or settings.engine.pool.checkedin() == 0, "database connection opened"
assert get_listener_manager.cache_info().currsize == 0, "listeners loaded before the fork"
loaded = [
    n for n, f in vars(plugins_manager).items() if hasattr(f, "cache_info") and f.cache_info().currsize
]
assert not loaded, f"plugins loaded before the fork: {loaded}"
print("ok", len(new), "modules")
