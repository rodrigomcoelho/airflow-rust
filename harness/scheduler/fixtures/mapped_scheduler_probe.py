"""Mapped scheduler probes: a literal expansion that succeeds with its downstream, a literal
expansion with one failing instance (downstream upstream_failed), and a zero-length expansion in
the middle of a Dag."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import DAG, task, task_group

DEFAULTS = {
    "schedule": timedelta(days=1),
    "start_date": datetime(2024, 1, 1),
    "catchup": False,
    "tags": ["harness"],
}

with DAG(dag_id="mapped_scheduler_probe", **DEFAULTS) as dag:

    @task
    def produce(value):
        return value * 2

    @task
    def consume(values):
        return sum(values)

    consume(produce.expand(value=[1, 2, 3]))

with DAG(dag_id="mapped_fail_probe", **DEFAULTS) as fail_dag:

    @task
    def produce(value):
        if value == 2:
            raise ValueError(f"value {value} fails")
        return value * 2

    @task
    def consume(values):
        return sum(values)

    consume(produce.expand(value=[1, 2, 3]))

with DAG(dag_id="mapped_zero_probe", **DEFAULTS) as zero_dag:

    @task
    def empty_source():
        return []

    @task
    def mid(value):
        return value

    @task
    def after_mid(value):
        return value

    after_mid(mid.expand(value=empty_source()))

with DAG(dag_id="mapped_runtime_probe", **DEFAULTS) as runtime_dag:

    @task
    def source():
        return [10, 20, 30]

    @task
    def other():
        return ["a", "b"]

    @task
    def value(value):
        return value

    @task
    def pair(value, other):
        return f"{value}{other}"

    @task
    def kwargs_task(value, other):
        return f"{value}{other}"

    @task
    def pair_source():
        return [{"value": 1, "other": "a"}, {"value": 2, "other": "b"}]

    @task
    def consume(values):
        return sum(values)

    expanded = value.expand(value=source())
    consume(expanded)
    pair.expand(value=source(), other=other())
    kwargs_task.expand_kwargs(pair_source())
    value.override(task_id="second").expand(value=expanded)

    @task_group
    def group(number):
        @task
        def inside(number):
            return number

        inside(number)

    group.expand(number=source())

    @task_group
    def group2(number):
        @task
        def inside2(number):
            return number

        inside2(number)

    # A mapped group whose input is a mapped task outside every group: no shared coordinate.
    group2.expand(number=expanded)
