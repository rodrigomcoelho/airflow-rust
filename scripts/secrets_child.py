#!/usr/bin/env python3
"""Long-lived bridge to the configured custom secrets backend.

The backend class is user/provider code, so it only ever loads here, in Python; the Rust
Execution API owns the rest of the 3.4.1 lookup order (configured backend, environment,
metastore). Airflow is imported once, then the child serves JSON request lines on stdin
concurrently and answers each with one JSON line on the protocol channel:

    {"request": 7, "kind": "connection", "conn_id": "<conn id>", "team": null|"<team>"}
    {"request": 8, "kind": "variable", "key": "<key>", "team": null|"<team>"}

Replies repeat the request number: ``{"request": 7, "status": "ok", "connection": {...}}``,
``{"status": "ok", "value": "..."}``, ``{"status": "not_found"}``, ``{"status": "denied"}`` or
``{"status": "error", "class": "...", "backend": "..."}``. An exception message is never sent
back (it may quote a secret), only the class and backend names.

fd 1 is the protocol: a duplicate is kept for replies, then stderr is moved over fd 1 and
``sys.stdout`` before Airflow (or the backend, or anything it imports) can print. Threads match
the reference's sync routes, which already run backends in a thread pool.
"""

from __future__ import annotations

import os
import sys


def main() -> int:
    # Keep the real stdout for the protocol, then make fd 1 (and print) stderr. This must run
    # before Airflow or the backend is imported: a backend that prints on import would
    # otherwise interleave with the reply lines.
    protocol = os.fdopen(os.dup(1), "w", buffering=1)
    os.dup2(2, 1)
    sys.stdout = sys.stderr

    import json
    import threading
    from concurrent.futures import ThreadPoolExecutor

    from airflow._shared.secrets_backend.base import call_secrets_backend_method
    from airflow.configuration import get_custom_secret_backend
    from airflow.models import Connection
    from airflow.sdk.exceptions import AirflowSecretsBackendAccessDenied

    write_lock = threading.Lock()

    def reply(payload: dict) -> None:
        line = json.dumps(payload)
        with write_lock:
            protocol.write(line + "\n")
            protocol.flush()

    backend = get_custom_secret_backend(worker_mode=False)
    if backend is None:
        reply({"status": "error", "class": "NoConfiguredBackend"})
        return 1
    backend._set_connection_class(Connection)
    backend_name = type(backend).__name__
    # The Rust parent waits for this before it starts a request's timeout: importing Airflow is
    # part of starting the child, not of the lookup.
    reply({"status": "ready", "backend": backend_name})

    def connection_fields(conn) -> dict:
        return {
            "conn_id": conn.conn_id,
            "conn_type": conn.conn_type,
            "host": conn.host,
            "schema": conn.schema,
            "login": conn.login,
            "password": conn.get_password(),
            "port": conn.port,
            "extra": conn.get_extra(),
        }

    def work(request: dict) -> None:
        number = request.get("request")
        team = request.get("team")
        try:
            if request.get("kind") == "connection":
                conn = call_secrets_backend_method(
                    backend.get_connection, team_name=team, conn_id=request["conn_id"]
                )
                if conn is None:
                    reply({"request": number, "status": "not_found"})
                else:
                    reply(
                        {
                            "request": number,
                            "status": "ok",
                            "connection": connection_fields(conn),
                        }
                    )
            elif request.get("kind") == "variable":
                value = call_secrets_backend_method(
                    backend.get_variable, team_name=team, key=request["key"]
                )
                if value is None:
                    reply({"request": number, "status": "not_found"})
                else:
                    reply({"request": number, "status": "ok", "value": value})
            else:
                reply(
                    {
                        "request": number,
                        "status": "error",
                        "class": "UnknownRequest",
                        "backend": backend_name,
                    }
                )
        except AirflowSecretsBackendAccessDenied as err:
            reply(
                {
                    "request": number,
                    "status": "denied",
                    "class": type(err).__name__,
                    "backend": backend_name,
                }
            )
        except Exception as err:  # noqa: BLE001 - one bad lookup must not kill the child
            reply(
                {
                    "request": number,
                    "status": "error",
                    "class": type(err).__name__,
                    "backend": backend_name,
                }
            )

    threads = int(os.environ.get("RUST_EXECUTION_SECRETS_THREADS") or 32)
    with ThreadPoolExecutor(max_workers=max(threads, 1)) as executor:
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            try:
                request = json.loads(line)
            except ValueError:
                continue
            executor.submit(work, request)
    return 0


if __name__ == "__main__":
    sys.exit(main())
