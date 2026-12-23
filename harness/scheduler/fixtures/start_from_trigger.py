"""start_from_trigger fixture: the scheduler must defer a ready task, not queue it.

Every task class here has ``start_from_trigger`` on, so a scheduler that does
not defer sends it to a worker, where ``execute`` raises.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.sdk.bases.operator import BaseOperator
from airflow.triggers.base import BaseTrigger, StartTriggerArgs, TriggerEvent


class ValueTrigger(BaseTrigger):
    """Fires once with a value; the template field renders from the runtime TI."""

    template_fields = ("value",)

    def __init__(self, value: str = "", sleep: float = 0.0, name: str = "value"):
        super().__init__()
        self.value = value
        self.sleep = sleep
        self.name = name

    def serialize(self):
        return (
            "start_from_trigger.ValueTrigger",
            {"value": self.value, "sleep": self.sleep, "name": self.name},
        )

    async def run(self):
        import os
        from pathlib import Path

        # What the triggerer rendered for this TI: the harness compares these lines.
        directory = Path(os.environ.get("TRIGGER_FIXTURE_DIR", "/tmp/trigger_fixture"))
        directory.mkdir(parents=True, exist_ok=True)
        with (directory / "start_from_trigger.log").open("a") as handle:
            handle.write(f"{self.name}:{self.value}\n")
        if self.sleep:
            await asyncio.sleep(self.sleep)
        yield TriggerEvent({"value": self.value, "name": self.name})


class StartOperator(BaseOperator):
    start_from_trigger = True
    template_fields = ("value",)
    value = ""
    start_trigger_args = StartTriggerArgs(
        trigger_cls="start_from_trigger.ValueTrigger",
        trigger_kwargs={"value": "plain", "name": "plain"},
        next_method="execute_complete",
    )

    def execute(self, context):
        raise RuntimeError("a start_from_trigger task never runs in the worker")

    def execute_complete(self, context, event=None):
        return event


class TemplatedStartOperator(StartOperator):
    value = "t-{{ params.tag }}"
    start_trigger_args = StartTriggerArgs(
        trigger_cls="start_from_trigger.ValueTrigger",
        trigger_kwargs={"value": "tpl-{{ params.tag }}", "name": "templated"},
        next_method="execute_complete",
    )


class MappedStartOperator(StartOperator):
    start_trigger_args = StartTriggerArgs(
        trigger_cls="start_from_trigger.ValueTrigger",
        trigger_kwargs={"value": "m-{{ ti.map_index }}", "name": "mapped"},
        next_method="execute_complete",
    )


class TimeoutStartOperator(StartOperator):
    start_trigger_args = StartTriggerArgs(
        trigger_cls="start_from_trigger.ValueTrigger",
        trigger_kwargs={"value": "timeout", "sleep": 3600, "name": "timeout"},
        next_method="execute_complete",
        timeout=timedelta(seconds=20),
    )


with DAG(
    dag_id="start_from_trigger",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    params={"tag": "T"},
    tags=["harness"],
) as dag:
    plain = StartOperator(task_id="plain")
    templated = TemplatedStartOperator(task_id="templated")
    mapped = MappedStartOperator.partial(task_id="mapped").expand(value=["m0", "m1"])
    timeout = TimeoutStartOperator(task_id="timeout")
