from datetime import datetime, timedelta

from airflow.providers.standard.operators.hitl import ApprovalOperator
from airflow.sdk import DAG

with DAG("hitl", schedule=None, start_date=datetime(2026, 1, 1), tags=["harness"]) as dag:
    ApprovalOperator(task_id="approve", subject="Approve the canary?")
    # The scheduler sweep resolves both when the response deadline passes: the first with its
    # defaults, the second with the timeout failure event.
    ApprovalOperator(
        task_id="timeout_default",
        subject="Approve by default?",
        defaults="Approve",
        response_timeout=timedelta(seconds=1),
    )
    ApprovalOperator(
        task_id="timeout_fail",
        subject="Nobody answers",
        response_timeout=timedelta(seconds=1),
    )
