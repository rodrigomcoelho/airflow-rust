"""Triggerer semantics fixture DAG: multi-event, timeout, user cancel, blocking, healthy.

Each task only defers when the DAG run's ``conf.scenario`` names it, so one scenario runs at a
time and its markers are unambiguous. Triggers are built inside ``execute()`` from plain
serializable arguments, like a real deferrable operator.
"""

from __future__ import annotations

import importlib
from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.sdk.bases.operator import BaseOperator


class DeferOperator(BaseOperator):
    def __init__(self, scenario, trigger_name, trigger_kwargs=None, timeout=None, **kwargs):
        super().__init__(**kwargs)
        self.scenario = scenario
        self.trigger_name = trigger_name
        self.trigger_kwargs = trigger_kwargs or {}
        self.timeout = timeout

    def execute(self, context):
        if context["dag_run"].conf.get("scenario") != self.scenario:
            return None
        fixtures = importlib.import_module("trigger_fixtures")
        trigger = getattr(fixtures, self.trigger_name)(**self.trigger_kwargs)
        self.defer(trigger=trigger, method_name="execute_complete", timeout=self.timeout)

    def execute_complete(self, context, event=None):
        return event


with DAG(
    dag_id="trigger_semantics",
    description="Triggerer semantics fixture",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["harness"],
) as dag:
    multi = DeferOperator(
        task_id="multi",
        scenario="multi",
        trigger_name="MultiEventTrigger",
        trigger_kwargs={"events": 2},
    )
    timeout = DeferOperator(
        task_id="timeout",
        scenario="timeout",
        trigger_name="SleepTrigger",
        trigger_kwargs={"name": "timeout"},
        timeout=timedelta(seconds=3),
    )
    user = DeferOperator(
        task_id="user", scenario="user", trigger_name="SleepTrigger", trigger_kwargs={"name": "user"}
    )
    sigterm = DeferOperator(
        task_id="sigterm",
        scenario="sigterm",
        trigger_name="SleepTrigger",
        trigger_kwargs={"name": "sigterm"},
    )
    blocking = DeferOperator(
        task_id="blocking",
        scenario="blocking",
        trigger_name="BlockingTrigger",
        trigger_kwargs={"seconds": 20},
    )
    healthy_blocking = DeferOperator(
        task_id="healthy_blocking", scenario="blocking", trigger_name="HealthyTrigger"
    )
    printing = DeferOperator(
        task_id="printing", scenario="printing", trigger_name="PrintingTrigger"
    )
    no_event = DeferOperator(
        task_id="no_event", scenario="no-event", trigger_name="NoEventTrigger"
    )
    # The harness flips this constant after the run is created: the run stays on the old Dag
    # version while the triggerer must resolve the latest one (an unversioned bundle).
    START_FROM_TRIGGER_TEMPLATE = True
    template = DeferOperator(
        task_id="template",
        scenario="template",
        trigger_name="TemplatedTrigger",
        trigger_kwargs={"value": "tpl-{{ ti.task_id }}"},
    )
    # `start_from_trigger` is a BaseOperator field, not a constructor argument.
    template.start_from_trigger = START_FROM_TRIGGER_TEMPLATE
    sdk = DeferOperator(
        task_id="sdk",
        scenario="sdk",
        trigger_name="SdkCallsTrigger",
        trigger_kwargs={"name": "sdk"},
    )
    init_sdk = DeferOperator(
        task_id="init_sdk",
        scenario="sdk",
        trigger_name="InitSdkTrigger",
        trigger_kwargs={"name": "init-sdk"},
    )
    thread_sdk = DeferOperator(
        task_id="thread_sdk",
        scenario="sdk",
        trigger_name="ThreadSdkTrigger",
        trigger_kwargs={"name": "thread-sdk"},
    )
    bad_import = DeferOperator(
        task_id="bad_import", scenario="bad-import", trigger_name="BadImportTrigger"
    )
    healthy_import = DeferOperator(
        task_id="healthy_import",
        scenario="bad-import",
        trigger_name="HealthyTrigger",
        trigger_kwargs={"name": "healthy-import"},
    )
