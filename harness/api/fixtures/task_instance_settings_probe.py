"""Task-instance setting fold probe: plain, decorated, stub and mapped tasks."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pendulum
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, TriggerRule, task
from kubernetes.client import models as k8s

PLAIN_EXECUTOR_CONFIG = {
    "cfg_key": "plain-value",
    "count": 2,
    "nested": {"a": [True, None, 1.5]},
    "pair": (1, "two"),
    "tags": {1, 2},
    "when": datetime(2026, 1, 2, 3, 4, 5, 678901, tzinfo=timezone.utc),
    "delay": timedelta(days=1, seconds=2, microseconds=3),
    "tz": pendulum.timezone("Europe/London"),
}
MAPPED_EXECUTOR_CONFIG = {
    "cfg_key": "mapped-value",
    "pod_override": k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="tc-mapped-pod")),
}


with DAG(
    dag_id="task_instance_settings_probe",
    schedule=timedelta(days=1),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["task-instance-settings"],
) as dag:
    plain_default = EmptyOperator(task_id="plain_default")

    plain_set = EmptyOperator(
        task_id="plain_set",
        retries=4,
        pool="plain_pool",
        pool_slots=2,
        queue="plain_queue",
        priority_weight=5,
        weight_rule="absolute",
        executor="CeleryExecutor",
        executor_config=PLAIN_EXECUTOR_CONFIG,
        task_display_name="Plain Pretty",
        end_date=datetime(2027, 1, 1),
    )

    plain_json = EmptyOperator(
        task_id="plain_json",
        executor_config={
            "cfg_key": "json-value",
            "count": 2,
            "nested": {"flag": True, "none": None, "ratio": 1.5},
            "items": [1, "two", False],
        },
    )

    @task(
        task_id="decorated",
        retries=3,
        pool="decorated_pool",
        queue="decorated_queue",
        priority_weight=2,
        weight_rule="downstream",
        executor="CeleryExecutor",
        task_display_name="Decorated Pretty",
    )
    def decorated_body():
        return "decorated"

    decorated = decorated_body()

    stub_task = EmptyOperator(
        task_id="stub_task",
        retries=1,
        pool="stub_pool",
        queue="stub_queue",
    )
    stub_task.is_stub = True

    window_task = EmptyOperator(
        task_id="window_task",
        end_date=datetime(2026, 6, 1),
    )

    @task(task_id="mapped_source")
    def mapped_source():
        return [1, 2]

    mapped_source_task = mapped_source()

    @task(
        task_id="mapped_fields",
        retries=2,
        pool="mapped_pool",
        pool_slots=3,
        queue="mapped_queue",
        priority_weight=7,
        weight_rule="upstream",
        executor="CeleryExecutor",
        executor_config=MAPPED_EXECUTOR_CONFIG,
        task_display_name="Mapped Pretty",
        execution_timeout=timedelta(seconds=45),
        trigger_rule=TriggerRule.ALL_DONE,
        depends_on_past=True,
        wait_for_downstream=True,
        retry_delay=timedelta(seconds=30),
        retry_exponential_backoff=2.0,
        max_retry_delay=timedelta(seconds=120),
    )
    def mapped_fields_body(x):
        return x

    mapped_fields = mapped_fields_body.expand(x=mapped_source_task)

    @task(task_id="mapped_default")
    def mapped_default_body(x):
        return x

    mapped_default = mapped_default_body.expand(x=mapped_source_task)

    plain_default >> plain_set >> decorated >> mapped_source_task >> mapped_fields
    mapped_source_task >> mapped_default
