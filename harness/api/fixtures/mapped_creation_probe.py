"""Mapped creation probe: every expansion shape a run meets when it is created."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import DAG, task, task_group

with DAG(
    dag_id="mapped_creation_probe",
    schedule=timedelta(days=1),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["harness"],
) as dag:

    @task
    def source():
        return [10, 20, 30]

    @task
    def pair_source():
        return [{"value": 1, "other": "a"}, {"value": 2, "other": "b"}]

    @task
    def empty_source():
        return []

    @task
    def literal(value):
        return value

    @task
    def cross(value, other):
        return value

    @task
    def from_xcom(value):
        return value

    @task
    def zero_root(value):
        return value

    @task
    def zero_upstream(value):
        return value

    @task
    def kwargs_xcom(value, other):
        return value

    @task
    def kwargs_literal(value, other):
        return value

    @task
    def second_order(value):
        return value

    @task
    def consume(value):
        return value

    @task
    def collection(value):
        return value

    @task(start_date=datetime(2027, 1, 1))
    def future_start():
        return 1

    @task(end_date=datetime(2020, 1, 1))
    def past_end():
        return 1

    literal.expand(value=[1, 2, 3])
    cross.expand(value=[1, 2], other=["a", "b", "c"])
    zero_root.expand(value=[])
    zero_upstream.expand(value=empty_source())
    expanded = from_xcom.expand(value=source())
    kwargs_xcom.expand_kwargs(pair_source())
    kwargs_literal.expand_kwargs([{"value": 1, "other": "a"}, {"value": 2, "other": "b"}])
    second_order.expand(value=expanded)
    consume(expanded)
    collection.expand(value={"a": 1, "b": 2})
    collection.override(task_id="collection_tuple").expand(value=(1, 2, 3))
    future_start()
    past_end()

    @task_group
    def group_literal(number):
        @task
        def add(number):
            return number + 1

        @task
        def times(number):
            return number * 2

        add(number)
        times(number)

    group_literal.expand(number=[1, 2])

    @task_group
    def group_xcom(number):
        @task
        def inside(number):
            return number

        inside(number)

    group_xcom.expand(number=source())

    @task_group
    def nested_group(number):
        @task
        def nested_work(value):
            return value

        nested_work(number)

    nested_group.expand(number=[1, 2, 3])
