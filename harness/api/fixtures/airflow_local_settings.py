"""Policy fixture: a task_instance_mutation_hook that rewrites routing fields.

Copied into the stack config folder by harness/api/mutation-hook.sh, so every Airflow
process of the stack imports it exactly as a deployment would.
"""


def task_instance_mutation_hook(ti, dag_run=None):
    if ti.task_id == "boom":
        raise RuntimeError("mutation hook boom")
    operator = ti.operator or ""
    ti.queue = f"{ti.queue}.{operator}.{ti.try_number}"
    if operator == "BashOperator":
        ti.pool = "hook_pool"
    ti.priority_weight = (ti.priority_weight or 0) + 10 * ti.try_number + len(operator)
