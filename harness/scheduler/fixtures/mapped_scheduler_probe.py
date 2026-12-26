"""Mapped scheduler probes: a literal expansion that succeeds with its downstream, a literal
expansion with one failing instance (downstream upstream_failed), and a zero-length expansion in
the middle of a Dag."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import DAG, get_current_context, task, task_group
from airflow.sdk.exceptions import AirflowSkipException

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

# Per-index dependencies: inside one mapped task group, b[i] depends on a[i] only.
with DAG(dag_id="mapped_index_fail_probe", **DEFAULTS) as index_fail_dag:

    @task_group
    def group(number):
        @task
        def first(number):
            if number == 1:
                raise ValueError(f"number {number} fails")
            return number

        @task
        def second(number):
            return number * 10

        second(first(number))

    group.expand(number=[1, 2, 3])

# A skipped index skips only its own downstream instance under all_success.
with DAG(dag_id="mapped_index_skip_probe", **DEFAULTS) as index_skip_dag:

    @task_group
    def group(number):
        @task
        def first(number):
            if number == 2:
                raise AirflowSkipException(f"number {number} skips")
            return number

        @task
        def second(number):
            return number * 10

        second(first(number))

    group.expand(number=[1, 2, 3])

# Nested groups: the outer index is the high digit of the flat map index (2 x 2).
with DAG(dag_id="mapped_nested_probe", **DEFAULTS) as nested_dag:

    @task_group
    def outer(number):
        @task
        def first(number):
            if number == 2:
                raise ValueError(f"number {number} fails")
            return number

        value = first(number)

        @task_group
        def inner(other):
            @task
            def second(left, right):
                return left + right

            second(other, value)

        inner.expand(other=[10, 20])

    outer.expand(number=[1, 2])

# A rule that runs on every index whether its own upstream failed or not.
with DAG(dag_id="mapped_all_done_probe", **DEFAULTS) as all_done_dag:

    @task_group
    def group(number):
        @task
        def first(number):
            if number == 1:
                raise ValueError(f"number {number} fails")
            return number

        @task(trigger_rule="all_done")
        def second(number):
            return number * 10

        second(first(number))

    group.expand(number=[1, 2, 3])

# Every index fails: one_failed runs each of them.
with DAG(dag_id="mapped_one_failed_probe", **DEFAULTS) as one_failed_dag:

    @task_group
    def group(number):
        @task
        def first(number):
            raise ValueError(f"number {number} fails")

        @task(trigger_rule="one_failed")
        def second(number):
            return number * 10

        second(first(number))

    group.expand(number=[1, 2, 3])

# Per-index setup and teardown: setup index 0 fails, so only work[0] and teardown[0] fail;
# work[1], work[2] and their teardowns run.
with DAG(dag_id="mapped_setup_probe", **DEFAULTS) as setup_probe_dag:

    @task_group
    def group(number):
        @task
        def setup_task(number):
            if number == 1:
                raise ValueError(f"number {number} fails")
            return number

        @task
        def work(number):
            return number

        @task
        def after_work(number):
            return number

        @task
        def teardown_task(number):
            return number

        setup = setup_task(number).as_setup()
        first = work(number)
        second = after_work(first)
        setup >> first
        second >> teardown_task(number).as_teardown(setups=setup)

    group.expand(number=[1, 2, 3])

# Summary instance after a branch: a skipped outside upstream next to an expanded in-group one.
with DAG(dag_id="mapped_summary_probe", **DEFAULTS) as summary_probe_dag:

    @task
    def outside():
        raise AirflowSkipException("outside skips")

    skipped = outside()

    @task_group
    def group(number):
        @task
        def first(number):
            return number

        @task(trigger_rule="none_failed_min_one_success")
        def second(number, extra):
            return number + extra

        second(first(number), skipped)

    group.expand(number=[1, 2, 3])

# Run-time versions: the group expands over an XCom, so a placeholder exists first.
with DAG(dag_id="mapped_index_runtime_probe", **DEFAULTS) as index_runtime_dag:

    @task
    def source():
        return [1, 2, 3]

    @task_group
    def group(number):
        @task
        def first(number):
            if number == 1:
                raise ValueError(f"number {number} fails")
            return number

        @task
        def second(number):
            return number * 10

        second(first(number))

    group.expand(number=source())

with DAG(dag_id="mapped_setup_runtime_probe", **DEFAULTS) as setup_runtime_dag:

    @task
    def source():
        return [1, 2, 3]

    @task_group
    def group(number):
        @task
        def setup_task(number):
            if number == 1:
                raise ValueError(f"number {number} fails")
            return number

        @task
        def work(number):
            return number

        @task
        def after_work(number):
            return number

        @task
        def teardown_task(number):
            return number

        setup = setup_task(number).as_setup()
        first = work(number)
        second = after_work(first)
        setup >> first
        second >> teardown_task(number).as_teardown(setups=setup)

    group.expand(number=source())

with DAG(dag_id="mapped_nested_runtime_probe", **DEFAULTS) as nested_runtime_dag:

    @task
    def source():
        return [1, 2]

    @task_group
    def outer(number):
        @task
        def first(number):
            if number == 2:
                raise ValueError(f"number {number} fails")
            return number

        value = first(number)

        @task_group
        def inner(other):
            @task
            def second(left, right):
                return left + right

            second(other, value)

        inner.expand(other=[10, 20])

    outer.expand(number=source())

with DAG(dag_id="mapped_summary_runtime_probe", **DEFAULTS) as summary_runtime_dag:

    @task
    def source():
        return [1, 2, 3]

    @task
    def outside():
        raise AirflowSkipException("outside skips")

    skipped = outside()

    @task_group
    def group(number):
        @task
        def first(number):
            return number

        @task(trigger_rule="none_failed_min_one_success")
        def second(number, extra):
            return number + extra

        second(first(number), skipped)

    group.expand(number=source())

# A short circuit inside a mapped group decides per index: index 1 skips its own tasks,
# including the downstream one it does not directly precede.
with DAG(dag_id="mapped_branch_probe", **DEFAULTS) as branch_dag:

    @task_group
    def group(number):
        @task.short_circuit
        def gate(number):
            return number == 1

        @task
        def first(number):
            return number

        @task
        def second(number):
            return number

        after_gate = first(number)
        gate(number) >> after_gate
        second(after_gate)

    group.expand(number=[1, 2])

# A real branch inside a mapped group: each index follows its own side.
with DAG(dag_id="mapped_real_branch_probe", **DEFAULTS) as real_branch_dag:

    @task_group
    def group(number):
        @task.branch
        def gate(number):
            # Inside a group the branch returns the fully qualified task ids.
            return "group.left" if number == 1 else "group.right"

        @task
        def left(number):
            return number

        @task
        def right(number):
            return number

        gate(number) >> [left(number), right(number)]

    group.expand(number=[1, 2])

# A branch outside the group whose direct child is inside it: the unmapped decision
# is read at index -1 for every expanded instance.
with DAG(dag_id="mapped_outside_branch_probe", **DEFAULTS) as outside_branch_dag:

    @task.branch
    def gate():
        return "elsewhere"

    @task_group
    def group(number):
        @task
        def inside(number):
            return number

        inside(number)

    @task
    def elsewhere():
        return "elsewhere"

    gate() >> [group.expand(number=[1, 2]), elsewhere()]

# A gate that runs again with the other answer: the first try leaves a stale
# decision and fails, so the retried instance is not finished yet.
with DAG(dag_id="mapped_stale_branch_probe", **DEFAULTS) as stale_branch_dag:

    @task_group
    def group(number):
        @task.branch(retries=1, retry_delay=timedelta(seconds=60))
        def gate(number):
            ti = get_current_context()["ti"]
            if ti.try_number == 1:
                ti.xcom_push(
                    key="skipmixin_key",
                    value={"followed": ["group.left"], "skipped": ["group.right"]},
                )
                raise ValueError("the first try leaves a stale decision")
            return "group.right"

        @task
        def left(number):
            return number

        @task
        def right(number):
            return number

        gate(number) >> [left(number), right(number)]

    group.expand(number=[1])

# A branch in an inner mapped group (2 x 2): each expand input resolves its own field from
# the flat index (index % length), so neighbours in one outer group decide differently.
with DAG(dag_id="mapped_nested_branch_probe", **DEFAULTS) as nested_branch_dag:

    @task_group
    def outer(n):
        @task_group
        def inner(m):
            @task.branch
            def gate(n, m):
                return "outer.inner.left" if n == 1 else "outer.inner.right"

            @task
            def left(n, m):
                return n * 10 + m

            @task
            def right(n, m):
                return n * 10 + m

            gate(n, m) >> [left(n, m), right(n, m)]

        inner.expand(m=[0, 1])

    outer.expand(n=[0, 1])

with DAG(dag_id="mapped_revise_probe", **DEFAULTS) as revise_dag:

    @task
    def shrink_src():
        ti = get_current_context()["ti"]
        return ["a", "b", "c", "d"] if ti.try_number <= 1 else ["a", "b", "c"]

    @task
    def grow_src():
        ti = get_current_context()["ti"]
        return ["a", "b"] if ti.try_number <= 1 else ["a", "b", "c"]

    @task
    def grow_cleared_src():
        ti = get_current_context()["ti"]
        return ["a", "b"] if ti.try_number <= 1 else ["a", "b", "c"]

    @task(retries=2)
    def shrink_out(value):
        return value

    @task(retries=2)
    def grow_out(value):
        return value

    @task(retries=2)
    def grow_cleared_out(value):
        return value

    shrink_out.expand(value=shrink_src())
    grow_out.expand(value=grow_src())
    grow_cleared_out.expand(value=grow_cleared_src())
