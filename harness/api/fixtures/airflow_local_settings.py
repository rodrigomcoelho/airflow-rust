"""Policy fixture: a task_instance_mutation_hook that rewrites routing fields.

Copied into the stack config folder by harness/api/mutation-hook.sh, so every Airflow
process of the stack imports it exactly as a deployment would.
"""


def task_instance_mutation_hook(ti, dag_run=None):
    if ti.task_id == "boom":
        raise RuntimeError("mutation hook boom")
    if ti.task_id == "identity":
        ti.dag_id = "mutation_hook_elsewhere"
    operator = ti.operator or ""
    # Keep the executed retry tasks on the default Celery queue; other tasks stay unexecuted
    # and still prove queue mutation.
    if ti.task_id == "parked" and ti.state == "up_for_retry":
        ti.state = "skipped"
    if ti.task_id not in ("flaky", "parked"):
        ti.queue = f"{ti.queue}.{operator}.{ti.try_number}"
    if operator == "BashOperator":
        ti.pool = "hook_pool"
    ti.priority_weight = (ti.priority_weight or 0) + 10 * ti.try_number + len(operator)
    # In place: the reference persists it on flush, the port must see it too.
    ti.executor_config["hooked"] = ti.try_number
