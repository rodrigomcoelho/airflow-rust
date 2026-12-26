"""Python side of `task_instance_mutation_hook`: probe once, then hold the user code.

The Rust parent never imports user code. This child prepares ``sys.path`` exactly like
``airflow.settings.initialize()`` (config and plugins folders appended), answers whether a hook is
registered, and when one is, stays alive to run it over batches of task instances.

The protocol is JSON lines on a private duplicate of fd 1; fd 1 is redirected to stderr, so prints
and log records of the hook reach the parent log instead of the protocol.

Probe: without ``airflow_local_settings`` on ``sys.path`` and without an ``airflow.policy`` entry
point nothing from airflow is imported. Otherwise ``airflow.settings`` is imported (which loads the
policy plugins and then the local settings, in the reference order) and the answer is
``getattr(task_instance_mutation_hook, "is_noop", False)``, the same expression 3.4.1 uses.

Mutate: one request carries the serialized Dag document (only when the child does not have that
version and hash yet), the dag_run fields and a batch of task instances. For each instance the
child rebuilds the objects 3.4.1 builds, runs the hook the same number of times at the same place,
and answers only the columns whose value changed:

- ``create``: ``TI(task, ...)`` (first hook call from ``__init__`` -> ``refresh_from_task`` with no
  dag_run) then ``hook(ti, dag_run=run)``;
- ``refresh``: the stored row applied over ``TI(task, ...)`` (no hook from the constructor) then one
  ``hook(ti, dag_run=run)``, the ``clear_task_instances``/``schedule_tis`` refresh;
- ``mapped``: ``hook(ti, dag_run=run)`` then ``refresh_from_task(task, dag_run=run)`` (its own hook).

A changed identity column is an error, never ignored. Values cross the boundary in the form the
Postgres columns accept: timestamps as ISO strings, ``executor_config`` as hex-prefixed bytea,
JSONB columns as JSON.
"""
import copy
import importlib.metadata
import importlib.util
import json
import os
import pickle
import sys

PROTOCOL = os.fdopen(os.dup(1), "w", buffering=1)
os.dup2(2, 1)

DEFAULT_AIRFLOW_HOME = os.path.join(os.path.expanduser("~"), "airflow")

COLUMNS = (
    "state",
    "start_date",
    "end_date",
    "duration",
    "try_number",
    "max_tries",
    "working_set",
    "archived_reason",
    "hostname",
    "unixname",
    "pool",
    "pool_slots",
    "queue",
    "priority_weight",
    "operator",
    "custom_operator_name",
    "is_stub",
    "queued_dttm",
    "scheduled_dttm",
    "queued_by_job_id",
    "last_heartbeat_at",
    "pid",
    "executor",
    "executor_config",
    "updated_at",
    "rendered_map_index",
    "context_carrier",
    "external_executor_id",
    "trigger_id",
    "trigger_timeout",
    "next_method",
    "next_kwargs",
    "task_display_name",
    "retry_delay_override",
    "retry_reason",
    "retry_at",
)
IDENTITY = ("id", "task_id", "dag_id", "run_id", "region_index", "region_id", "dag_version_id")
DATETIME_COLUMNS = frozenset(
    (
        "start_date",
        "end_date",
        "queued_dttm",
        "scheduled_dttm",
        "last_heartbeat_at",
        "updated_at",
        "trigger_timeout",
        "retry_at",
    )
)
BYTES_COLUMNS = frozenset(("executor_config",))
JSON_COLUMNS = frozenset(("context_carrier", "next_kwargs"))
# `refresh_from_task` writes these from the task before the hook runs; the stored row must not
# overwrite them in refresh mode.
TASK_REFRESHED = frozenset(
    (
        "queue",
        "pool",
        "pool_slots",
        "priority_weight",
        "executor",
        "executor_config",
        "operator",
        "custom_operator_name",
        "is_stub",
    )
)

# Columns behind a read-only hybrid property: a stored row is written to the mapped attribute.
MAPPED_ATTRIBUTE = {
    "task_display_name": "_task_display_property_value",
    "rendered_map_index": "_rendered_map_index",
}

DAG_CACHE = {}
DAG_CACHE_LIMIT = 4


def emit(record):
    PROTOCOL.write(json.dumps(record, separators=(",", ":"), default=_not_serializable) + "\n")
    PROTOCOL.flush()


def _not_serializable(value):
    raise TypeError(f"{type(value).__name__} is not JSON serializable")


def _noop(*args, **kwargs):
    return None


# ---------------------------------------------------------------------------------------------
# sys.path and the probe
# ---------------------------------------------------------------------------------------------
def prepare_sys_path():
    """`prepare_syspath_for_config_and_plugins` (`settings.py:806-814`): append, never insert.

    The two folders are resolved by the parent from the real Airflow configuration (env, then
    airflow.cfg, then defaults) and handed over, so a `plugins_folder` set only in the file is
    not missed. The public variables remain the fallback for a manual run of this script.
    """
    home = (
        os.environ.get("RUST_TI_MUTATION_AIRFLOW_HOME")
        or os.environ.get("AIRFLOW_HOME")
        or DEFAULT_AIRFLOW_HOME
    )
    plugins = (
        os.environ.get("RUST_TI_MUTATION_PLUGINS_FOLDER")
        or os.environ.get("AIRFLOW__CORE__PLUGINS_FOLDER")
        or os.path.join(home, "plugins")
    )
    for path in (os.path.join(home, "config"), plugins):
        if path not in sys.path:
            sys.path.append(path)


def has_local_settings():
    try:
        return importlib.util.find_spec("airflow_local_settings") is not None
    except (ImportError, ValueError):
        # A broken finder or parent package: let the real import decide.
        return True


def has_policy_entry_point():
    try:
        try:
            points = importlib.metadata.entry_points(group="airflow.policy")
        except TypeError:  # Python < 3.10 has no group keyword
            points = importlib.metadata.entry_points().get("airflow.policy", [])
        return any(points)
    except Exception:
        return True


def hook_enabled():
    import airflow.settings

    return not getattr(airflow.settings.task_instance_mutation_hook, "is_noop", False)


# ---------------------------------------------------------------------------------------------
# Value encoding: the Postgres column input form
# ---------------------------------------------------------------------------------------------
def encode(column, value):
    if value is None:
        return None
    if column in DATETIME_COLUMNS:
        return isoformat(value)
    if column in BYTES_COLUMNS:
        # SQLAlchemy's PickleType flushes with the highest protocol; match its bytes.
        return "\\x" + pickle.dumps(value, protocol=pickle.HIGHEST_PROTOCOL).hex()
    if column in JSON_COLUMNS:
        # A detached copy: the hook may mutate the stored object in place.
        return json.loads(json.dumps(value))
    if hasattr(value, "value") and not isinstance(value, (str, int, float, bool)):
        value = value.value
    if isinstance(value, (str, int, float, bool)):
        return value
    raise TypeError(f"{column} holds a {type(value).__name__}, which the task_instance column cannot store")


def isoformat(value):
    from datetime import datetime, timezone

    if not isinstance(value, datetime):
        raise TypeError(f"expected a datetime, got {type(value).__name__}")
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.isoformat()


def decode(column, value):
    if value is None:
        return None
    if column in DATETIME_COLUMNS:
        import pendulum

        return pendulum.parse(value)
    if column in BYTES_COLUMNS:
        return pickle.loads(bytes.fromhex(value[2:]))
    return value


# ---------------------------------------------------------------------------------------------
# Object reconstruction
# ---------------------------------------------------------------------------------------------
def uuid_or_none(value):
    if value is None:
        return None
    import uuid

    return uuid.UUID(value) if not isinstance(value, uuid.UUID) else value


def load_dag(document):
    if not document:
        return None
    version = document.get("version_id")
    digest = document.get("hash")
    cached = DAG_CACHE.pop(version, None)
    if cached is not None and cached[0] == digest:
        DAG_CACHE[version] = cached
        return cached[1]
    data = document.get("data")
    if data is None:
        raise ValueError(f"the child has no Dag for version {version}")
    from airflow.serialization.serialized_objects import DagSerialization

    dag = DagSerialization.from_dict(data)
    DAG_CACHE[version] = (digest, dag)
    while len(DAG_CACHE) > DAG_CACHE_LIMIT:
        DAG_CACHE.pop(next(iter(DAG_CACHE)))
    return dag


def build_ti(task, item, active):
    from airflow.models.taskinstance import TaskInstance

    kwargs = {
        "dag_version_id": uuid_or_none(item.get("dag_version_id")),
        "run_id": item["run_id"],
        "region_id": uuid_or_none(item.get("region_id")),
        "region_index": int(item.get("region_index", -1)),
    }
    # Deserialized tasks of one Dag share the default executor_config dict, and the hook of the
    # constructor mutates it in place. Constructing over a private copy keeps every call
    # independent: the baseline is always the pristine value and each instance keeps its own.
    shared = task.executor_config
    task.executor_config = copy.deepcopy(shared)
    try:
        if active:
            ti = TaskInstance(task, **kwargs)
        else:
            import airflow.models.taskinstance as module

            original = module.task_instance_mutation_hook
            module.task_instance_mutation_hook = _noop
            try:
                ti = TaskInstance(task, **kwargs)
            finally:
                module.task_instance_mutation_hook = original
    finally:
        task.executor_config = shared
    ti.id = uuid_or_none(item.get("id"))
    ti.executor_config = copy.deepcopy(ti.executor_config)
    return ti


def apply_row(ti, row, include_refreshed=False):
    for column in COLUMNS:
        if column not in row:
            continue
        if column in TASK_REFRESHED and not include_refreshed:
            continue
        setattr(ti, MAPPED_ATTRIBUTE.get(column, column), decode(column, row[column]))


def build_run(payload, dag):
    from airflow.models.dagrun import DagRun

    def dt(key):
        return decode("start_date", payload.get(key))

    interval = None
    if payload.get("data_interval_start") is not None:
        interval = (dt("data_interval_start"), dt("data_interval_end"))
    run = DagRun(
        dag_id=payload.get("dag_id"),
        run_id=payload.get("run_id"),
        logical_date=dt("logical_date"),
        run_after=dt("run_after"),
        start_date=dt("start_date"),
        conf=payload.get("conf"),
        state=payload.get("state"),
        run_type=payload.get("run_type"),
        data_interval=interval,
        triggered_by=payload.get("triggered_by"),
        triggering_user_name=payload.get("triggering_user_name"),
        bundle_version=payload.get("bundle_version"),
        partition_key=payload.get("partition_key"),
    )
    run.id = payload.get("id")
    run.queued_at = dt("queued_at")
    run.end_date = dt("end_date")
    run.clear_number = payload.get("clear_number") or 0
    run.created_dag_version_id = uuid_or_none(payload.get("created_dag_version_id"))
    run.dag = dag
    return run


def snapshot(ti):
    """Encode now: a hook that mutates executor_config in place must not change the baseline."""
    values = {}
    for column in COLUMNS:
        try:
            values[column] = encode(column, getattr(ti, column, None))
        except Exception:
            values[column] = ("__unencodable__", repr(getattr(ti, column, None)))
    for column in IDENTITY:
        values[column] = _identity(getattr(ti, column, None))
    return values


def changes(before, final):
    out = {}
    for column in COLUMNS:
        after = encode(column, getattr(final, column, None))
        if before[column] == after:
            continue
        out[column] = after
    for column in IDENTITY:
        if before[column] != _identity(getattr(final, column, None)):
            raise ValueError(f"task_instance_mutation_hook changed the identity column {column}")
    return out


def _identity(value):
    return None if value is None else str(value)


# ---------------------------------------------------------------------------------------------
# Requests
# ---------------------------------------------------------------------------------------------
def mutate(request):
    from airflow.models.taskinstance import TaskInstance  # noqa: F401  (import once, hold it)
    from airflow.settings import task_instance_mutation_hook

    dag = load_dag(request.get("dag"))
    run = build_run(request.get("run") or {}, dag)
    mode = request.get("mode") or "create"
    if mode not in ("create", "refresh", "mapped"):
        raise ValueError(f"unknown mode {mode!r}")
    results = []
    for item in request.get("tis") or []:
        if dag is None:
            raise ValueError("a mutation request without a Dag document")
        task = dag.get_task(item["task_id"])
        row = item.get("row") or {}
        baseline = build_ti(task, item, active=False)
        baseline.dag_run = run
        if mode == "refresh":
            apply_row(baseline, row, include_refreshed=True)
        # Before the hook: it may mutate values shared with the baseline in place.
        before = snapshot(baseline)
        final = build_ti(task, item, active=mode in ("create", "mapped"))
        final.dag_run = run
        if mode == "refresh":
            apply_row(final, row)
            task_instance_mutation_hook(final, dag_run=run)
        elif mode == "create":
            task_instance_mutation_hook(final, dag_run=run)
        else:
            task_instance_mutation_hook(final, dag_run=run)
            final.refresh_from_task(task, dag_run=run)
        results.append({"id": item.get("id"), "changes": changes(before, final)})
    return {"ok": True, "tis": results}


def handle(request):
    op = request.get("op")
    if op == "mutate":
        return mutate(request)
    raise ValueError(f"unknown op {op!r}")


def main():
    prepare_sys_path()
    if not has_local_settings() and not has_policy_entry_point():
        emit({"ok": True, "hook": False})
        return
    try:
        enabled = hook_enabled()
    except Exception as error:
        import traceback

        traceback.print_exc()
        emit({"ok": False, "error": {"type": type(error).__name__, "message": str(error)}})
        raise
    emit({"ok": True, "hook": enabled})
    if not enabled:
        return
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        request = json.loads(line)
        try:
            response = handle(request)
        except Exception as error:
            import traceback

            traceback.print_exc()
            response = {"ok": False, "error": {"type": type(error).__name__, "message": str(error)}}
        # Echo the request id in both directions: the parent never pairs a stale answer.
        response["id"] = request.get("id")
        try:
            emit(response)
        except Exception as error:
            emit(
                {
                    "id": request.get("id"),
                    "ok": False,
                    "error": {"type": type(error).__name__, "message": str(error)},
                }
            )


if __name__ == "__main__":
    main()
