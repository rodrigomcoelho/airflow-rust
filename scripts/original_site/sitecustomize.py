"""Lets the Rust front door evict users from FAB's cache in the Python api-server behind it.

FAB caches users in memory and evicts them on its own writes, some of which the Rust routes now
make. This adds `POST /auth/rust/evict?users=1,2`, answered only with the secret the front door
gave its child. Python imports this file at start because the front door puts its directory on the
child's PYTHONPATH, so api-server worker processes get it too; as in FAB, an eviction reaches the
one worker that serves it.
"""

import hmac
import importlib.abc
import importlib.machinery
import os
import sys

_TARGET = "airflow.providers.fab.auth_manager.fab_auth_manager"


def _add_eviction(auth_manager, app, key):
    from starlette.responses import Response
    from starlette.routing import Route

    async def evict(request):
        sent = request.headers.get("x-rust-evict-key", "")
        if not hmac.compare_digest(sent.encode(), key.encode()):
            return Response(status_code=404)
        for user in request.query_params.get("users", "").split(","):
            auth_manager.evict_cached_user(int(user))
        return Response(status_code=204)

    # First: the Flask app mounted at "/" would take it otherwise.
    app.router.routes.insert(0, Route("/rust/evict", evict, methods=["POST"]))


class _Eviction(importlib.abc.MetaPathFinder):
    def find_spec(self, name, path, target=None):
        if name != _TARGET:
            return None
        spec = importlib.machinery.PathFinder.find_spec(name, path)
        if spec is None:
            return None
        load = spec.loader.exec_module

        def exec_module(module):
            load(module)
            manager = module.FabAuthManager
            build = manager.get_fastapi_app

            def get_fastapi_app(self):
                app = build(self)
                _add_eviction(manager, app, os.environ["RUST_ORIGINAL_EVICT_KEY"])
                return app

            manager.get_fastapi_app = get_fastapi_app

        spec.loader.exec_module = exec_module
        return spec


if os.environ.get("RUST_ORIGINAL_EVICT_KEY"):
    sys.meta_path.insert(0, _Eviction())
