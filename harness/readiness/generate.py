#!/usr/bin/env python
"""Generate ``reference.json`` for the task-instance readiness port.

Every outcome in the golden is produced by the pinned Airflow 3.4.0 reference
(``reference/airflow``) running in memory: the serialized DAGs are deserialized
with ``DagSerialization.deserialize_dag`` and each dependency class is called on
real ``TaskInstance``/``DagRun`` objects.  No database is touched; the pieces
that would read it are replaced at the seams the reference itself defines for
tests (``DagRun.get_task_instances``, ``PrevDagrunDep._has_tis`` and friends).

Usage::

    .venv/bin/python harness/readiness/generate.py
"""

from __future__ import annotations

import itertools
import json
import os
import random
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
os.environ.setdefault("AIRFLOW_HOME", str(ROOT / "config"))
os.environ.setdefault("AIRFLOW_CONFIG", str(ROOT / "config" / "airflow.cfg"))

from airflow._shared.timezones import timezone  # noqa: E402
from airflow.models.dagrun import DagRun  # noqa: E402
from airflow.models.taskinstance import TaskInstance  # noqa: E402
from airflow.serialization.definitions.mappedoperator import is_mapped  # noqa: E402
from airflow.serialization.serialized_objects import DagSerialization  # noqa: E402
from airflow.ti_deps.dep_context import DepContext  # noqa: E402
from airflow.ti_deps.deps.not_in_retry_period_dep import NotInRetryPeriodDep  # noqa: E402
from airflow.ti_deps.deps.prev_dagrun_dep import PrevDagrunDep  # noqa: E402
from airflow.ti_deps.deps.trigger_rule_dep import TriggerRuleDep  # noqa: E402
from airflow.utils.state import State, TaskInstanceState  # noqa: E402

NOW = datetime(2026, 1, 1, tzinfo=UTC)
FUTURE = NOW + timedelta(hours=1)
PAST = NOW - timedelta(hours=1)

# The states the golden enumerates. ``None`` is "not started"; ``running`` is
# the reference's name for any in-flight state that is not finished.
UPSTREAM_STATES: list[str | None] = [
    "success",
    "failed",
    "skipped",
    "upstream_failed",
    "removed",
    "running",
    None,
]

# States the scheduler writes when ``flag_upstream_failed`` is set.
WRITTEN = {
    TaskInstanceState.UPSTREAM_FAILED.value: "upstream_failed",
    TaskInstanceState.SKIPPED.value: "skipped",
}

CACHE: dict[tuple[str, str, str | None], TaskInstance] = {}


def deserialize(name: str) -> object:
    data = json.loads((ROOT / "harness" / "dagfacts" / "dags.json").read_text())
    return DagSerialization.deserialize_dag(data[name]["dag"])


def new_ti(task, state=None, run_id="golden") -> TaskInstance:
    return TaskInstance(task=task, dag_version_id=None, run_id=run_id, state=state)


def upstream_ti(dag, task_id: str, state: str | None) -> TaskInstance:
    key = (dag.dag_id, task_id, state)
    if key not in CACHE:
        CACHE[key] = new_ti(dag.get_task(task_id), state)
    return CACHE[key]


def new_dag_run(dag) -> DagRun:
    return DagRun(
        dag_id=dag.dag_id,
        run_id="golden",
        logical_date=NOW,
        run_type="manual",
        data_interval=(NOW, NOW),
        state="running",
    )


def writable_ti(task, dag) -> tuple[TaskInstance, DagRun, list[TaskInstance]]:
    """A TI whose ``set_state`` records the write instead of hitting a session."""
    ti = new_ti(task)
    dag_run = new_dag_run(dag)
    finished: list[TaskInstance] = []

    def get_task_instances(state=None, session=None):
        return finished

    def set_state(state, *, session=None):
        if ti.state == state:
            return False
        ti.state = state
        return True

    dag_run.get_task_instances = get_task_instances
    ti.get_dagrun = lambda **kwargs: dag_run
    ti.set_state = set_state
    return ti, dag_run, finished


def dep_outcome(ti: TaskInstance, dep) -> str:
    statuses = list(dep.get_dep_statuses(ti, DepContext(flag_upstream_failed=True), session=None))
    if all(status.passed for status in statuses):
        return "ready"
    return WRITTEN.get(ti.state, "not_ready")


# --------------------------------------------------------------------------- #
# Upstream assignments
# --------------------------------------------------------------------------- #

# The matrix only counts states, so one representative per count vector covers
# every distinct reference decision for a given number of upstreams.
def count_vector_assignments(n: int) -> list[tuple[str | None, ...]]:
    if n == 0:
        return [()]
    out: list[tuple[str | None, ...]] = []

    def walk(buckets: list[list[str | None]]) -> None:
        if len(buckets) == len(UPSTREAM_STATES) - 1:
            buckets.append([UPSTREAM_STATES[-1]] * (n - sum(map(len, buckets))))
            out.append(tuple(itertools.chain.from_iterable(buckets)))
            buckets.pop()
            return
        used = sum(map(len, buckets))
        for count in range(n - used + 1):
            buckets.append([UPSTREAM_STATES[len(buckets)]] * count)
            walk(buckets)
            buckets.pop()

    walk([])
    return out


def sample_assignments(n: int, seed: int = 0) -> list[tuple[str | None, ...]]:
    """All assignments up to 3 upstreams, all count vectors at 4, a sample above."""
    if n <= 3:
        return list(itertools.product(UPSTREAM_STATES, repeat=n))
    if n == 4:
        return count_vector_assignments(n)
    seen: set[tuple[str | None, ...]] = set()
    out: list[tuple[str | None, ...]] = []
    ordered: list[tuple[str | None, ...]] = []
    ordered.append(tuple(["success"] * n))
    ordered.append(tuple(["skipped"] * n))
    ordered.append(tuple([None] * n))
    for state in UPSTREAM_STATES:
        for index in range(n):
            combo = ["success"] * n
            combo[index] = state
            ordered.append(tuple(combo))
    rng = random.Random(seed)
    ordered.extend(tuple(rng.choice(UPSTREAM_STATES) for _ in range(n)) for _ in range(256))
    for combo in ordered:
        if combo not in seen:
            seen.add(combo)
            out.append(combo)
    return out


def stable(assignments: list[tuple[str | None, ...]]) -> list[tuple[str | None, ...]]:
    return list(dict.fromkeys(assignments))


# --------------------------------------------------------------------------- #
# Trigger rule records
# --------------------------------------------------------------------------- #


def upstream_ids(task) -> list[str]:
    return sorted(task.upstream_task_ids)


def setup_ids(task) -> list[str]:
    return sorted(rel.task_id for rel in task.upstream_list if rel.is_setup)


def trigger_rule_record(dag, task, rule: str, assignment: tuple[str | None, ...]) -> dict:
    ids = upstream_ids(task)
    ti, _, finished = writable_ti(task, dag)
    finished.extend(upstream_ti(dag, task_id, state) for task_id, state in zip(ids, assignment) if state in State.finished)
    previous = task.trigger_rule
    task.trigger_rule = rule
    try:
        outcome = dep_outcome(ti, TriggerRuleDep())
    finally:
        task.trigger_rule = previous
    setups = set(setup_ids(task))
    return {
        "dag_id": dag.dag_id,
        "task_id": task.task_id,
        "rule": rule,
        "upstream": [
            {"task_id": task_id, "state": state, "is_setup": task_id in setups}
            for task_id, state in zip(ids, assignment)
        ],
        "outcome": outcome,
    }


def representative_task(dag):
    """A non-mapped task with downstreams, so wait_for_downstream is meaningful."""
    candidates = [t for t in dag.task_dict.values() if not is_mapped(t)]
    return max(candidates, key=lambda t: (len(t.downstream_task_ids), t.task_id))


def corpus_rule_records(dag) -> list[dict]:
    records = []
    for task in dag.task_dict.values():
        if is_mapped(task):  # ADR-031: mapped tasks are out of scope for v1.
            continue
        if any(is_mapped(rel) for rel in task.upstream_list):
            # The reference counts the mapped expansion (a DB query); out of scope too.
            continue
        rule = getattr(task.trigger_rule, "value", task.trigger_rule)
        ids = upstream_ids(task)
        for assignment in sample_assignments(len(ids)):
            records.append(trigger_rule_record(dag, task, rule, assignment))
    return records


# Rules the corpus does not exercise, evaluated by the same reference on real
# tasks: one with four upstreams, one teardown with a setup upstream, one with
# one upstream and one with none.
MATRIX_TASKS = [
    ("example_bash_operator", "run_this_last"),
    ("example_setup_teardown", "root_teardown"),
    ("example_bash_operator", "show_dag_folder_stats"),
    ("example_bash_operator", "runme_0"),
]

ALL_RULES = [
    "all_success",
    "all_failed",
    "all_done",
    "all_done_min_one_success",
    "all_done_setup_success",
    "one_success",
    "one_failed",
    "one_done",
    "none_failed",
    "none_skipped",
    "always",
    "none_failed_min_one_success",
    "all_skipped",
]


def matrix_records(dags: dict) -> list[dict]:
    records = []
    for dag_id, task_id in MATRIX_TASKS:
        dag = dags[dag_id]
        task = dag.get_task(task_id)
        n = len(upstream_ids(task))
        assignments = sample_assignments(n, seed=7)
        own_rule = getattr(task.trigger_rule, "value", task.trigger_rule)
        for rule in ALL_RULES:
            if rule == own_rule:  # already covered by the corpus pass
                continue
            for assignment in assignments:
                records.append(trigger_rule_record(dag, task, rule, assignment))
    return records


# --------------------------------------------------------------------------- #
# PrevDagrunDep records
# --------------------------------------------------------------------------- #


def previous_ti_scenario(dag, task, previous, depends_on_past: bool, wait_for_downstream: bool) -> str:
    ti, dag_run, _ = writable_ti(task, dag)
    previous_run = new_dag_run(dag) if previous is not None else None
    task_state = None if previous is None else previous.get("task_state")
    downstream_state = None if previous is None else previous.get("downstream_state")
    has_ti = previous is not None and "task_state" in previous
    unsuccessful = 0 if task_state in ("success", "skipped") else 1
    has_unsuccessful_downstream = downstream_state is not None and downstream_state not in ("success", "skipped")

    previous_task_state = task.depends_on_past
    previous_wait = task.wait_for_downstream
    task.depends_on_past = depends_on_past
    task.wait_for_downstream = wait_for_downstream
    try:
        with (
            patch.object(DagRun, "get_previous_dagrun", return_value=previous_run),
            patch.object(DagRun, "get_previous_scheduled_dagrun", return_value=previous_run),
            patch.object(
                PrevDagrunDep,
                "_has_tis",
                staticmethod(lambda dagrun, task_id, session=None: has_ti),
            ),
            patch.object(
                PrevDagrunDep,
                "_count_unsuccessful_tis",
                staticmethod(lambda dagrun, task_id, session=None: unsuccessful),
            ),
            patch.object(
                PrevDagrunDep,
                "_has_unsuccessful_dependants",
                staticmethod(lambda dagrun, task, session=None: has_unsuccessful_downstream),
            ),
        ):
            return dep_outcome(ti, PrevDagrunDep())
    finally:
        task.depends_on_past = previous_task_state
        task.wait_for_downstream = previous_wait


PREV_SCENARIOS: list[dict] = [
    {"previous_run": None},
    {"previous_run": {"task_state": None}},
    {"previous_run": {"task_state": "success"}},
    {"previous_run": {"task_state": "skipped"}},
    {"previous_run": {"task_state": "failed"}},
    {"previous_run": {"task_state": "running"}},
    {"previous_run": {"task_state": "removed"}},
    {"previous_run": {"task_state": "upstream_failed"}},
]


def prev_records(dag) -> list[dict]:
    task = representative_task(dag)
    records = []
    for scenario in PREV_SCENARIOS:
        for depends_on_past in (False, True):
            records.append(
                {
                    "dag_id": dag.dag_id,
                    "task_id": task.task_id,
                    "depends_on_past": depends_on_past,
                    "wait_for_downstream": False,
                    "previous_run": scenario["previous_run"],
                    "outcome": previous_ti_scenario(
                        dag, task, scenario["previous_run"], depends_on_past, False
                    ),
                }
            )
    for downstream in (None, "success", "skipped", "failed", "running", "removed", "upstream_failed"):
        previous = {"task_state": "success", "downstream_state": downstream}
        records.append(
            {
                "dag_id": dag.dag_id,
                "task_id": task.task_id,
                "depends_on_past": True,
                "wait_for_downstream": True,
                "previous_run": previous,
                "outcome": previous_ti_scenario(dag, task, previous, True, True),
            }
        )
    return records


# --------------------------------------------------------------------------- #
# NotInRetryPeriodDep records
# --------------------------------------------------------------------------- #

RETRY_SCENARIOS: list[tuple[str | None, str | None]] = [
    ("up_for_retry", "future"),
    ("up_for_retry", "past"),
    (None, "future"),
    ("success", "future"),
    ("failed", "past"),
    ("running", "future"),
]


def retry_record(dag, task, state: str | None, retry_at: str | None) -> dict:
    ti = new_ti(task, state)
    ti.retry_at = FUTURE if retry_at == "future" else PAST if retry_at == "past" else None
    ti.end_date = PAST - timedelta(days=1)
    outcome = dep_outcome(ti, NotInRetryPeriodDep())
    return {
        "dag_id": dag.dag_id,
        "task_id": task.task_id,
        "state": state,
        "retry_at": None
        if retry_at is None
        else (FUTURE if retry_at == "future" else PAST).isoformat().replace("+00:00", "Z"),
        "outcome": outcome,
    }


def retry_records(dag) -> list[dict]:
    task = representative_task(dag)
    return [retry_record(dag, task, state, retry_at) for state, retry_at in RETRY_SCENARIOS]


# --------------------------------------------------------------------------- #


def main() -> int:
    data = json.loads((ROOT / "harness" / "dagfacts" / "dags.json").read_text())
    dags = {name: DagSerialization.deserialize_dag(payload["dag"]) for name, payload in data.items()}

    trigger_rule = []
    previous_run = []
    retry_period = []
    with patch.object(timezone, "utcnow", return_value=NOW):
        for name in sorted(dags):
            dag = dags[name]
            trigger_rule.extend(corpus_rule_records(dag))
            previous_run.extend(prev_records(dag))
            retry_period.extend(retry_records(dag))
        trigger_rule.extend(matrix_records(dags))

    reference = {
        "trigger_rule": trigger_rule,
        "prev_dagrun": previous_run,
        "not_in_retry_period": retry_period,
    }
    target = Path(__file__).resolve().parent / "reference.json"
    target.write_text(json.dumps(reference, indent=1, sort_keys=False) + "\n")
    counts = {key: len(value) for key, value in reference.items()}
    print(f"wrote {target}: {counts}")
    outcomes = {}
    for record in trigger_rule:
        outcomes[record["outcome"]] = outcomes.get(record["outcome"], 0) + 1
    print(f"trigger rule outcomes: {outcomes}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
