"""A tiny customer-style secrets backend for the A/B harness: no real secrets.

It implements both supported shapes: ``get_connection`` (returns a Connection) and
``get_variable``. Values carry the ``team_name`` it received so the harness can prove the
Execution API forwards the caller's team.
"""

from __future__ import annotations

import json

from airflow.secrets import BaseSecretsBackend


class FakeBackend(BaseSecretsBackend):
    def get_connection(self, conn_id: str, team_name: str | None = None):
        from airflow.models import Connection

        if conn_id == "backend_conn":
            return Connection(
                conn_id=conn_id,
                conn_type="http",
                host="backend.example",
                schema="backend-schema",
                login="backend-login",
                password="backend-password",
                port=9090,
                extra=json.dumps({"from": "backend", "team": team_name}),
            )
        if conn_id == "backend_denied":
            from airflow.sdk.exceptions import AirflowSecretsBackendAccessDenied

            raise AirflowSecretsBackendAccessDenied("no access to this connection")
        if conn_id == "backend_broken":
            raise RuntimeError("backend exploded with a secret-looking message")
        return None

    def get_variable(self, key: str):
        # Deliberately the pre-3.2 signature (no team_name): the dispatcher must omit it.
        if key == "backend_var":
            return "backend-value"
        if key == "backend_denied":
            from airflow.sdk.exceptions import AirflowSecretsBackendAccessDenied

            raise AirflowSecretsBackendAccessDenied("no access to this variable")
        if key == "backend_broken":
            raise RuntimeError("backend exploded with a secret-looking message")
        return None


class LegacySignatureBackend(FakeBackend):
    """A pre-3.2 backend: no ``team_name`` parameter at all."""

    def get_connection(self, conn_id: str):
        if conn_id == "legacy_conn":
            from airflow.models import Connection

            return Connection(conn_id=conn_id, conn_type="generic", host="legacy.example")
        return None

    def get_variable(self, key: str):
        if key == "legacy_var":
            return "legacy-value"
        return None
