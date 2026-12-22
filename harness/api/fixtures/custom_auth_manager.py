# A minimal custom auth manager for the front-door harness: SimpleAuthManager with one Dag
# denied. A subclass of SimpleAuthManager is a custom manager, so the front door must not
# authorize its requests with its native Simple/FAB rules.
from airflow.api_fastapi.auth.managers.simple.simple_auth_manager import SimpleAuthManager

DENIED_DAG = "ui_parity_healthy"


class DenyOneDagAuthManager(SimpleAuthManager):
    def is_authorized_dag(self, *, method, user, access_entity=None, details=None):
        if details is not None and details.id == DENIED_DAG:
            return False
        return super().is_authorized_dag(
            method=method, user=user, access_entity=access_entity, details=details
        )
