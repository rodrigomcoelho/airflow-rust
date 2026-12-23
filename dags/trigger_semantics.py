"""Triggerer semantics fixture DAG: multi-event, timeout, user cancel, blocking, healthy.

Each task only defers when the DAG run's ``conf.scenario`` names it, so one scenario runs at a
time and its markers are unambiguous. Triggers are built inside ``execute()`` from plain
serializable arguments, like a real deferrable operator.
"""

from __future__ import annotations

import importlib
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import DAG
from airflow.sdk.bases.operator import BaseOperator


class DeferOperator(BaseOperator):
    template_fields = ("trigger_kwargs",)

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
    two_a = DeferOperator(
        task_id="two_a",
        scenario="two",
        trigger_name="CountingTrigger",
        trigger_kwargs={"name": "two-a"},
    )
    two_b = DeferOperator(
        task_id="two_b",
        scenario="two",
        trigger_name="CountingTrigger",
        trigger_kwargs={"name": "two-b"},
    )
    gate = DeferOperator(
        task_id="gate",
        scenario="gate",
        trigger_name="GateTrigger",
        trigger_kwargs={"name": "gate"},
    )
    def _callback_marker(name):
        def _callback(context):
            directory = Path(
                os.environ.get("TRIGGER_FIXTURE_DIR", "/opt/airflow/logs/trigger_fixture")
            )
            directory.mkdir(parents=True, exist_ok=True)
            with (directory / "markers.log").open("a") as handle:
                handle.write(f"callback-{name}\n")

        return _callback

    cb_yes = DeferOperator(
        task_id="cb_yes",
        scenario="callback",
        trigger_name="SuccessTrigger",
        trigger_kwargs={"name": "cb-yes"},
        on_success_callback=_callback_marker("cb-yes"),
    )
    cb_no = DeferOperator(
        task_id="cb_no",
        scenario="callback",
        trigger_name="SuccessTrigger",
        trigger_kwargs={"name": "cb-no"},
    )
    fail_cb = DeferOperator(
        task_id="fail_cb",
        scenario="callbacks",
        trigger_name="RetryTrigger",
        trigger_kwargs={"name": "fail-cb"},
        retries=0,
        on_failure_callback=_callback_marker("fail-cb"),
    )
    retry_cb = DeferOperator(
        task_id="retry_cb",
        scenario="callbacks",
        trigger_name="RetryTrigger",
        trigger_kwargs={"name": "retry-cb"},
        retries=1,
        retry_delay=timedelta(seconds=5),
        on_retry_callback=_callback_marker("retry-cb"),
    )
    retry = DeferOperator(
        task_id="retry",
        scenario="retry",
        trigger_name="RetryTrigger",
        trigger_kwargs={"name": "retry"},
        retries=1,
        retry_delay=timedelta(seconds=5),
    )
    no_retry = DeferOperator(
        task_id="no_retry",
        scenario="no-retry",
        trigger_name="RetryTrigger",
        trigger_kwargs={"name": "no-retry"},
        retries=0,
    )
    shared_a = DeferOperator(
        task_id="shared_a", scenario="shared", trigger_name="SharedStreamTrigger",
        trigger_kwargs={"name": "shared-a"},
    )
    shared_b = DeferOperator(
        task_id="shared_b", scenario="shared", trigger_name="SharedStreamTrigger",
        trigger_kwargs={"name": "shared-b"},
    )
    shared_ends = DeferOperator(
        task_id="shared_ends", scenario="shared-ends", trigger_name="SharedStreamTrigger",
        trigger_kwargs={"name": "ends", "behavior": "ends"},
    )
    shared_raises = DeferOperator(
        task_id="shared_raises", scenario="shared-raises", trigger_name="SharedStreamTrigger",
        trigger_kwargs={"name": "raises", "behavior": "raises"},
    )
    shared_slow_a = DeferOperator(
        task_id="shared_slow_a", scenario="shared-slow", trigger_name="SharedStreamTrigger",
        trigger_kwargs={"name": "slow", "slow": 5.0},
    )
    shared_slow_b = DeferOperator(
        task_id="shared_slow_b", scenario="shared-slow", trigger_name="SharedStreamTrigger",
        trigger_kwargs={"name": "fast"},
    )
    shared_ack = DeferOperator(
        task_id="shared_ack", scenario="shared-ack", trigger_name="AckSharedStreamTrigger",
        trigger_kwargs={
            "dag_id": "{{ dag.dag_id }}",
            "run_id": "{{ run_id }}",
            "task_id": "{{ task.task_id }}",
        },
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
