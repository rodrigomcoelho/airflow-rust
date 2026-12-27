"""Turns off FAB's user cache in the Python api-server behind the Rust front door.

FAB caches users in memory and evicts them only on its own writes, which the Rust routes now make.
The cache is replaced after the module loads, so `[fab] cache_ttl` keeps its configured value and
source wherever the configuration is shown. Python imports this file at start because the front door
puts its directory on the child's PYTHONPATH, so api-server worker processes get it too.
"""

import importlib.abc
import importlib.machinery
import sys

_TARGET = "airflow.providers.fab.auth_manager.fab_auth_manager"


class _NoUserCache(importlib.abc.MetaPathFinder):
    def find_spec(self, name, path, target=None):
        if name != _TARGET:
            return None
        spec = importlib.machinery.PathFinder.find_spec(name, path)
        if spec is None:
            return None
        load = spec.loader.exec_module

        def exec_module(module):
            load(module)
            from cachetools import TTLCache

            module.FabAuthManager.cache = TTLCache(maxsize=1024, ttl=0)

        spec.loader.exec_module = exec_module
        return spec


sys.meta_path.insert(0, _NoUserCache())
