"""Deferral probe for harness/execution/deferral.sh.

Two independent tasks defer on a DateTimeTrigger ten seconds ahead and resume through the
Execution API. The first deferred with kwargs ({"token": 1}), the second with none (the /state
write defaults to {}). Neither has an upstream task, so the wait is measured from the task itself,
not from the Dag run's data interval.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.providers.standard.triggers.temporal import DateTimeTrigger
from airflow.sdk import DAG, BaseOperator


class DeferOnce(BaseOperator):
    def __init__(self, *, pass_kwargs: bool, **kwargs) -> None:
        super().__init__(**kwargs)
        self.pass_kwargs = pass_kwargs

    def execute(self, context):
        trigger = DateTimeTrigger(moment=datetime.now(timezone.utc) + timedelta(seconds=10))
        if self.pass_kwargs:
            self.defer(trigger=trigger, method_name="execute_complete", kwargs={"token": 1})
        self.defer(trigger=trigger, method_name="execute_complete")

    def execute_complete(self, context, event=None, token=None):
        if event is None:
            raise ValueError("deferral probe: the trigger event did not reach the resumed task")
        if token is not None and token != 1:
            raise ValueError(f"deferral probe: unexpected token {token!r}")
        return "resumed"


with DAG(
    dag_id="deferral_probe",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["harness"],
) as dag:
    DeferOnce(task_id="defer_with_kwargs", pass_kwargs=True)
    DeferOnce(task_id="defer_no_kwargs", pass_kwargs=False)
