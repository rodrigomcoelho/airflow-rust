"""`default_args` with every value type `harness/api/dag-details.sh` compares."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG
from kubernetes.client import models as k8s

with DAG(
    "dag_details_probe",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    dagrun_timeout=timedelta(days=1, hours=2, seconds=3, milliseconds=500),
    default_args={
        "owner": "probe",
        "retries": 2,
        "email": ["a@example.com"],
        "start_date": datetime(2026, 1, 2, 3, 4, 5, 678000, tzinfo=timezone.utc),
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(days=2, hours=1),
        "sla_seconds": timedelta(seconds=90, milliseconds=250),
        "zero": timedelta(0),
        "negative": timedelta(seconds=-90),
        "weeks": timedelta(days=400),
        "nested": {"inner": {"when": datetime(2026, 1, 1, tzinfo=timezone(timedelta(hours=2)))}},
        "pair": (1, "two"),
        "only": {"one"},
        "nothing": None,
        "empty": {},
        "executor_config": {"pod_override": k8s.V1Pod(metadata=k8s.V1ObjectMeta(labels={"a": "b"}))},
        "on_failure_callback": print,
    },
):
    pass

with DAG("dag_details_plain", schedule=None):
    pass
