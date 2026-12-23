"""start_from_trigger fixture: the scheduler creates the trigger; the triggerer renders it.

The harness flips ``VERSION_TAG`` after a run is created, so the run stays on the old Dag
version while the triggerer must resolve the latest one (an unversioned bundle): the rendered
marker carries the latest tag, never the run's.
"""

from __future__ import annotations

from datetime import datetime

from airflow.sdk import DAG
from airflow.sdk.bases.operator import BaseOperator
from airflow.triggers.base import StartTriggerArgs

START_FROM_TRIGGER = True
VERSION_TAG = "A"


class StartTriggerOperator(BaseOperator):
    start_from_trigger = START_FROM_TRIGGER
    # The triggerer renders only operator template fields that the trigger has and that
    # start_trigger_args passes to it.
    template_fields = ("value",)
    # Present so the worker can render the field on a normal execution too (the happy path runs
    # execute_complete from the triggerer's event).
    value = ""
    start_trigger_args = StartTriggerArgs(
        trigger_cls="trigger_fixtures.TemplatedTrigger",
        trigger_kwargs={"value": "tpl-{{ params.tag }}"},
        next_method="execute_complete",
    )

    def execute(self, context):
        raise RuntimeError("a start_from_trigger task never executes in the worker")

    def execute_complete(self, context, event=None):
        return event


with DAG(
    dag_id="trigger_start",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    params={"tag": VERSION_TAG},
    tags=["harness"],
) as dag:
    template = StartTriggerOperator(task_id="template")
