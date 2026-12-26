"""start_from_trigger fixture: the scheduler must defer a ready task, not queue it.

Every task class here has ``start_from_trigger`` on, so a scheduler that does
not defer sends it to a worker, where ``execute`` raises.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

from airflow.providers.standard.sensors.date_time import DateTimeSensorAsync
from airflow.sdk import DAG
from airflow.sdk.bases.operator import BaseOperator
from airflow.triggers.base import BaseTrigger, StartTriggerArgs, TriggerEvent


class ValueTrigger(BaseTrigger):
    """Fires once with a value; the template field renders from the runtime TI."""

    template_fields = ("value",)

    def __init__(
        self,
        value: str = "",
        sleep: float = 0.0,
        name: str = "value",
        when: datetime | None = None,
        delay: timedelta | None = None,
    ):
        super().__init__()
        self.value = value
        self.sleep = sleep
        self.name = name
        self.when = when
        self.delay = delay

    def serialize(self):
        # A datetime and a timedelta ride along: the stored kwargs must keep their
        # serialization envelopes.
        return (
            "start_from_trigger.ValueTrigger",
            {
                "value": self.value,
                "sleep": self.sleep,
                "name": self.name,
                "when": self.when,
                "delay": self.delay,
            },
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
    start_trigger_args = StartTriggerArgs(
        trigger_cls="start_from_trigger.ValueTrigger",
        trigger_kwargs={
            "value": "plain",
            "name": "plain",
            "when": datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc),
            "delay": timedelta(minutes=1, seconds=30),
        },
        next_method="execute_complete",
    )

    def __init__(self, *, value="", **kwargs):
        super().__init__(**kwargs)
        self.value = value

    def execute(self, context):
        raise RuntimeError("a start_from_trigger task never runs in the worker")

    def execute_complete(self, context, event=None):
        return event


class TemplatedStartOperator(StartOperator):
    def __init__(self, *, value="t-{{ params.tag }}", **kwargs):
        super().__init__(value=value, **kwargs)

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
    # execution_timeout is smaller than the trigger timeout: the stored trigger_timeout must
    # be capped by it (min of the two).
    execution_timeout = timedelta(seconds=30)
    start_trigger_args = StartTriggerArgs(
        trigger_cls="start_from_trigger.ValueTrigger",
        trigger_kwargs={"value": "timeout", "sleep": 3600, "name": "timeout"},
        next_method="execute_complete",
        timeout=timedelta(seconds=60),
    )


class NoArgsStartOperator(BaseOperator):
    # start_from_trigger is on but there are no start_trigger_args: 3.4.1 defer_task
    # returns False and schedule_tis queues the task normally.
    start_from_trigger = True

    def execute(self, context):
        return "no-args"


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
    # A real provider sensor: its start trigger kwargs carry a datetime.
    date_time = DateTimeSensorAsync(
        task_id="date_time",
        target_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
        start_from_trigger=True,
    )
    # start_from_trigger is on but no start_trigger_args: must run on a worker.
    no_args = NoArgsStartOperator(task_id="no_args")
