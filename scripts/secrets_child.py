#!/usr/bin/env python3
"""Long-lived bridge to the configured custom secrets backend.

The backend class is user/provider code, so it only ever loads here, in Python; the Rust
Execution API owns the rest of the 3.4.1 lookup order (configured backend, environment,
metastore). Airflow is imported once, then the child answers one JSON request per line on stdin
with one JSON reply per line on stdout:

    {"kind": "connection", "id": "<conn id>", "team": null|"<team>"}
    {"kind": "variable", "key": "<key>", "team": null|"<team>"}

Replies are ``{"status": "ok", "connection": {...}}``, ``{"status": "ok", "value": "..."}``,
``{"status": "not_found"}``, ``{"status": "denied", "class": "..."}`` or
``{"status": "error", "class": "..."}``. An exception message is never sent back (it may quote a
secret), only its class name.

The Rust side starts this process only when ``[secrets] backend`` is configured, and passes
``team_name`` through Airflow's own ``call_secrets_backend_method`` so backends with the pre-3.2
signature keep working.
"""

from __future__ import annotations

import json
import sys


def reply(payload: dict) -> None:
    sys.stdout.write(json.dumps(payload) + "\n")
    sys.stdout.flush()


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


def main() -> int:
    from airflow._shared.secrets_backend.base import call_secrets_backend_method
    from airflow.configuration import get_custom_secret_backend
    from airflow.models import Connection
    from airflow.sdk.exceptions import AirflowSecretsBackendAccessDenied

    backend = get_custom_secret_backend(worker_mode=False)
    if backend is None:
        reply({"status": "error", "class": "NoConfiguredBackend"})
        return 1
    backend._set_connection_class(Connection)

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            request = json.loads(line)
        except ValueError:
            reply({"status": "error", "class": "InvalidRequest"})
            continue
        kind = request.get("kind")
        team = request.get("team")
        try:
            if kind == "connection":
                conn = call_secrets_backend_method(
                    backend.get_connection, team_name=team, conn_id=request["id"]
                )
                if conn is None:
                    reply({"status": "not_found"})
                else:
                    reply({"status": "ok", "connection": connection_fields(conn)})
            elif kind == "variable":
                value = call_secrets_backend_method(
                    backend.get_variable, team_name=team, key=request["key"]
                )
                if value is None:
                    reply({"status": "not_found"})
                else:
                    reply({"status": "ok", "value": value})
            else:
                reply({"status": "error", "class": "UnknownRequest"})
        except AirflowSecretsBackendAccessDenied as err:
            reply({"status": "denied", "class": type(err).__name__})
        except Exception as err:  # noqa: BLE001 - one bad lookup must not kill the child
            reply({"status": "error", "class": type(err).__name__})
    return 0


if __name__ == "__main__":
    sys.exit(main())
