#!/usr/bin/env python3
"""Parse one DAG file with the reference's own code and report what the manager stores.

This is the parse child of the native dag-processor (ADR-036): Rust decides which file, when, and
what to do with the result; this process turns a file into `DagSerialization.to_dict` payloads,
import errors and warnings. It mirrors `dag_processing/processor.py:230-305` (`_parse_file` +
`_serialize_dags`), including the stability check and the XCom-backend guard.

Two modes:

    dagproc_child.py --file F --bundle-path P --bundle-name N
        print one JSON object on stdout.

    dagproc_child.py --manifest M --out-dir D [--next-runs|--callbacks]
        import Airflow once, then `fork()` per entry (one file per child, like the reference) and
        write `D/<index>.json`. Nothing is printed by the children.

    dagproc_child.py --pool
        long-lived warm parent for the Rust dag-processor pool: imports Airflow once, then reads
        JSON request lines on stdin (`mode`: bundles, bundle-refresh, discover, parse, priority,
        next-runs, callbacks, shutdown) and writes one JSON reply line per request.
        `bundle-refresh` initializes or refreshes one configured bundle in this process and
        returns its working copy path and version; every other mode forks per request, so requests
        run side by side and each reply carries the request's `id`. A `parse`/`priority`
        request names one file and streams its payload back through a pipe without touching the
        disk (a `manifest`/`out_dir` request still writes per-file JSON). Every user Dag/plugin
        path forks a child; the parent never imports user Dag code.

The document is the inner `serialized_dag.data` object, not the `LazyDeserializedDAG` wrapper.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime
import enum
import errno
import functools
import gc
import inspect
import json
import math
import os
import select
import signal
import sys
import time
import traceback
from pathlib import Path

# The fork child currently running in one of the batch loops. A timeout/termination signal in
# pool mode kills it before the worker exits so a hung Dag import cannot outlive the worker.
_active_pid: int | None = None


def _child_lifeline(parent_pid: int) -> None:
    """Break the fork child if the pool worker dies (Linux) and detect an already-missing parent."""
    if sys.platform.startswith("linux"):
        try:
            import ctypes

            # PR_SET_PDEATHSIG = 1: the kernel sends SIGKILL when the forking thread exits.
            ctypes.CDLL(None, use_errno=True).prctl(1, signal.SIGKILL, 0, 0, 0)
        except Exception:
            pass
    if os.getppid() != parent_pid:
        os._exit(1)


def _wait_child(pid: int, timeout: float | None = None) -> tuple[int, bool]:
    global _active_pid
    _active_pid = pid
    timed_out = False
    try:
        if timeout is None or timeout <= 0:
            _, status = os.waitpid(pid, 0)
        else:
            deadline = time.monotonic() + timeout
            while True:
                done, status = os.waitpid(pid, os.WNOHANG)
                if done:
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    _, status = os.waitpid(pid, 0)
                    timed_out = True
                    break
                time.sleep(min(0.01, remaining))
    finally:
        _active_pid = None
    return status, timed_out


def _timeout_result(entry: dict, timeout: float) -> dict:
    """Synthesize the DagBag import timeout payload for a child killed at the per-file timeout."""
    file = entry.get("file", "")
    bundle_path = entry.get("bundle_path", "")
    bundle_name = entry.get("bundle_name", "")
    try:
        relative = str(Path(file).relative_to(bundle_path))
    except ValueError:
        relative = file
    message = (
        f"DagBag import timeout for {file!r} after {timeout}s.\n"
        "Please take a look at these docs to improve your DAG import time:\n"
        "* https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html#top-level-python-code\n"
        "* https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html#reducing-dag-complexity"
    )
    try:
        from airflow.sdk.exceptions import AirflowTaskTimeout

        exc = AirflowTaskTimeout(message)
        stacktrace = "Traceback (most recent call last):\n" + "".join(
            traceback.format_exception_only(type(exc), exc)
        )
    except Exception:
        stacktrace = f"airflow.sdk.exceptions.AirflowTaskTimeout: {message}\n"
    return {
        "fileloc": file,
        "relative": relative,
        "bundle_name": bundle_name,
        "source_code": None,
        "dags": [],
        "import_errors": {relative: stacktrace},
        "warnings": [],
        "duration": timeout,
    }


def _terminate(signum: int, _frame: object) -> None:
    # Pool job children die with this process (`_child_lifeline`).
    pid = _active_pid
    if pid:
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    os._exit(128 + signum)


# --- neutral Dag IR (row D5) -------------------------------------------------
#
# The parse child returns plain object state after importing the user Dag; the Rust serializer
# owns the Airflow 3.4.1 serialized document schema. Values are tagged with their Python runtime
# kind (`k`), never with Airflow's `__type`/`__var` encoding. User/plugin hooks that 3.4.1 runs
# during serialization (custom timetable/mapper/window/wait-policy `serialize()`, custom deadline
# `serialize_reference()`, trigger `serialize()`, and template-field rendering) run here and
# their result is carried as an opaque pre-encoded value that Rust embeds verbatim.

_IR_TIMETABLE_NAMES = {
    "AssetAndTimeSchedule",
    "AssetOrTimeSchedule",
    "AssetTriggeredTimetable",
    "ContinuousTimetable",
    "CronDataIntervalTimetable",
    "CronPartitionTimetable",
    "CronTriggerTimetable",
    "DeltaDataIntervalTimetable",
    "DeltaTriggerTimetable",
    "EventsTimetable",
    "MultipleCronTriggerTimetable",
    "NullTimetable",
    "OnceTimetable",
    "PartitionedAssetTimetable",
    "PartitionedAtRuntime",
}
_IR_MAPPER_NAMES = {
    "AllowedKeyMapper",
    "ChainMapper",
    "FanOutMapper",
    "FixedKeyMapper",
    "IdentityMapper",
    "ProductMapper",
    "RollupMapper",
    "StartOfDayMapper",
    "StartOfHourMapper",
    "StartOfMonthMapper",
    "StartOfQuarterMapper",
    "StartOfWeekMapper",
    "StartOfYearMapper",
}
_IR_WINDOW_NAMES = {
    "DayWindow",
    "HourWindow",
    "MonthWindow",
    "QuarterWindow",
    "SegmentWindow",
    "WeekWindow",
    "YearWindow",
}
_IR_WAIT_POLICY_NAMES = {"MinimumCount", "WaitForAll"}
_IR_DEADLINE_BUILTIN_MODULES = (
    "airflow.sdk.definitions.deadline",
    "airflow.serialization.definitions.deadline",
    "airflow.models.deadline",
)


def _class_path(value_or_cls) -> str:
    cls = value_or_cls if isinstance(value_or_cls, type) else type(value_or_cls)
    module = getattr(cls, "__module__", "")
    qualname = getattr(cls, "__qualname__", getattr(cls, "__name__", "object"))
    return f"{module}.{qualname}" if module and module != "builtins" else qualname


def _mro_paths(cls) -> list[str]:
    return [_class_path(base) for base in cls.__mro__]


def _qualname(obj, *, use_qualname: bool = False, exclude_module: bool = False) -> str:
    if callable(obj) and hasattr(obj, "__module__"):
        if exclude_module:
            if hasattr(obj, "__qualname__"):
                return obj.__qualname__
            if hasattr(obj, "__name__"):
                return obj.__name__
            if isinstance(obj, functools.partial):
                return _qualname(obj.func, exclude_module=True)
            return type(obj).__qualname__
        if use_qualname and hasattr(obj, "__qualname__"):
            return f"{obj.__module__}.{obj.__qualname__}"
        if hasattr(obj, "__name__"):
            return f"{obj.__module__}.{obj.__name__}"
    cls = obj if isinstance(obj, type) else type(obj)
    name = getattr(cls, "__qualname__", getattr(cls, "__name__", "object"))
    module = getattr(cls, "__module__", "")
    if exclude_module:
        return name
    return f"{module}.{name}" if module and module != "builtins" else name


def _python_source(value):
    if isinstance(value, str):
        return value
    if value is None:
        return None
    source = None
    if isinstance(value, functools.partial):
        source = inspect.getsource(value.func)
    if source is None:
        try:
            source = inspect.getsource(value)
        except TypeError:
            pass
    if source is None:
        try:
            source = inspect.getsource(value.__call__)
        except (TypeError, AttributeError):
            pass
    if source is None:
        source = f"No source code available for {type(value)}"
    return source


def _object_state(value) -> dict:
    state: dict = {}
    try:
        if hasattr(value, "__dict__"):
            state.update(vars(value))
    except Exception:
        pass
    cls = type(value)
    try:
        import attrs

        if attrs.has(cls):
            for field in attrs.fields(cls):
                try:
                    state[field.name] = getattr(value, field.name)
                except Exception:
                    pass
    except Exception:
        pass
    try:
        import dataclasses

        if dataclasses.is_dataclass(value) and not isinstance(value, type):
            for field in dataclasses.fields(value):
                try:
                    state[field.name] = getattr(value, field.name)
                except Exception:
                    pass
    except Exception:
        pass
    for klass in cls.__mro__:
        slots = vars(klass).get("__slots__")
        if not slots:
            continue
        if isinstance(slots, str):
            slots = (slots,)
        for name in slots:
            if name in ("__dict__", "__weakref__"):
                continue
            try:
                state[name] = getattr(value, name)
            except Exception:
                pass
    return state


def _safe_str(value) -> str:
    try:
        return str(value)
    except Exception:
        return f"<{_class_path(value)} object>"


def _plain_json(value):
    """JSON-able hook result carried verbatim (user serializers must return JSON values)."""
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value
    if isinstance(value, enum.Enum):
        return _plain_json(value.value)
    if isinstance(value, dict):
        return {str(k): _plain_json(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain_json(v) for v in value]
    raise TypeError(f"hook result is not JSON-serializable: {type(value).__name__}")


def _render_template_field(template_field, name: str):
    """3.4.1 `serialize_template_field`; runs here because it invokes user hooks/secret masking."""
    from airflow._shared.secrets_masker import redact
    from airflow._shared.template_rendering import truncate_rendered_value
    from airflow.configuration import conf

    def serialize_object(obj):
        if obj is None or isinstance(obj, (str, int, float, bool)):
            return obj
        if isinstance(obj, dict):
            pairs = [(str(serialize_object(k)), serialize_object(v)) for k, v in obj.items()]
            return dict(sorted(pairs, key=lambda kv: kv[0]))
        if isinstance(obj, (list, tuple)):
            return [serialize_object(item) for item in obj]
        if isinstance(obj, (set, frozenset)):
            serialized = [serialize_object(e) for e in obj]
            return sorted(serialized, key=lambda x: (type(x).__name__, str(x)))
        if callable(inspect.getattr_static(obj, "serialize", None)):
            return serialize_object(obj.serialize())
        if getattr(type(obj), "__module__", "").startswith(
            ("kubernetes.", "kubernetes_asyncio.")
        ) and callable(inspect.getattr_static(obj, "to_dict", None)):
            return serialize_object(obj.to_dict())
        if callable(obj):
            return f"<callable {_qualname(obj, use_qualname=True)}>"
        if type(obj).__str__ is not object.__str__ or type(obj).__repr__ is not object.__repr__:
            return str(obj)
        return f"<{_qualname(type(obj), use_qualname=True)} object>"

    max_length = conf.getint("core", "max_templated_field_length")
    serialized = serialize_object(template_field)
    if len(str(serialized)) > max_length:
        rendered = redact(serialized, name)
        return truncate_rendered_value(str(rendered), max_length)
    return serialized


def _ir_params(params):
    items = []
    if params:
        if hasattr(params, "get_param"):
            for key in params:
                items.append([str(key), _ir_value(params.get_param(key))])
        elif isinstance(params, dict):
            for key, value in params.items():
                items.append([str(key), _ir_value(value)])
    return {"k": "params", "v": items}


def _ir_operator_links(links):
    out = []
    for link in links or ():
        out.append(
            {
                "name": _ir_value(getattr(link, "name", None)),
                "xcom_key": _ir_value(getattr(link, "xcom_key", None)),
            }
        )
    return {"k": "oplinks", "v": out}


def _ir_weight_rule(value):
    builtin = {
        "absolute": "absolute",
        "downstream": "downstream",
        "upstream": "upstream",
        "airflow.task.priority_strategy._AbsolutePriorityWeightStrategy": "absolute",
        "airflow.task.priority_strategy._DownstreamPriorityWeightStrategy": "downstream",
        "airflow.task.priority_strategy._UpstreamPriorityWeightStrategy": "upstream",
    }
    if isinstance(value, enum.Enum):
        return _ir_value(value)
    if isinstance(value, str):
        if value in builtin:
            return builtin[value]
        from airflow import plugins_manager

        if value not in plugins_manager.get_priority_weight_strategy_plugins():
            raise ValueError(f"Unknown priority strategy {value}")
        return value
    cls_path = _class_path(value)
    if cls_path in builtin:
        return builtin[cls_path]
    from airflow import plugins_manager

    if cls_path not in plugins_manager.get_priority_weight_strategy_plugins():
        raise ValueError(f"Unknown priority strategy {cls_path}")
    return {
        "k": "weight_rule",
        "cls": cls_path,
        "mro": _mro_paths(type(value)),
    }


def _is_builtin_family(value, names: set[str], prefixes: tuple[str, ...]) -> bool:
    cls = type(value)
    module = f"{cls.__module__}."
    return cls.__name__ in names and any(module.startswith(prefix) for prefix in prefixes)


def _has_mro_base(cls, bases: tuple[str, ...]) -> bool:
    return any(path in bases for path in _mro_paths(cls))


def _validate_custom_family(value, kind: str, cls_path: str) -> None:
    from airflow import plugins_manager

    getters = {
        "timetable": "get_timetables_plugins",
        "mapper": "get_partition_mapper_plugins",
        "window": "get_windows_plugins",
    }
    if kind == "wait_policy":
        raise ValueError(
            f"WaitPolicy class {cls_path!r} is not a built-in. Custom WaitPolicy subclasses "
            "are not supported; use one of the built-in policies under "
            "``airflow.partition_mappers.wait_policy``."
        )
    registered = getattr(plugins_manager, getters[kind])()
    if cls_path not in registered:
        messages = {
            "timetable": f"Timetable class {cls_path!r} is not registered or you have a top level database access that disrupted the session. Please check the airflow best practices documentation.",
            "mapper": f"PartitionMapper class {cls_path!r} could not be imported or you have a top level database access that disrupted the session.",
            "window": f"Window class {cls_path!r} is not registered. Custom Window subclasses must be registered via the ``windows`` attribute on an AirflowPlugin.",
        }
        raise ValueError(messages[kind])


def _ir_family_object(value, kind: str, seen: set[int]):
    cls = type(value)
    cls_path = _class_path(cls)
    names = {
        "timetable": _IR_TIMETABLE_NAMES,
        "mapper": _IR_MAPPER_NAMES,
        "window": _IR_WINDOW_NAMES,
        "wait_policy": _IR_WAIT_POLICY_NAMES,
    }[kind]
    prefixes = {
        "timetable": ("airflow.timetables.", "airflow.sdk.definitions.timetables."),
        "mapper": ("airflow.partition_mappers.", "airflow.sdk.definitions.partition_mappers."),
        "window": ("airflow.partition_mappers.window.", "airflow.sdk.definitions.partition_mappers.window."),
        "wait_policy": (
            "airflow.partition_mappers.wait_policy.",
            "airflow.sdk.definitions.partition_mappers.wait_policy.",
        ),
    }[kind]
    builtin = _is_builtin_family(value, names, prefixes)
    if not builtin:
        core_prefix = {
            "timetable": "airflow.timetables.",
            "mapper": "airflow.partition_mappers.",
            "window": "airflow.partition_mappers.window.",
            "wait_policy": "airflow.partition_mappers.wait_policy.",
        }[kind]
        if not cls_path.startswith(core_prefix):
            _validate_custom_family(value, kind, cls_path)
        opaque = _plain_json(value.serialize())
        return {
            "k": "object",
            "cls": cls_path,
            "mro": _mro_paths(cls),
            "opaque": opaque,
            "str": _safe_str(value),
        }
    state = _object_state(value)
    mapper_config = None
    if kind == "timetable" and cls.__name__ == "PartitionedAssetTimetable":
        config = state.pop("partition_mapper_config", {}) or {}
        mapper_config = {
            "k": "list",
            "v": [
                [_ir_value(asset, seen), _ir_value(mapper, seen)]
                for asset, mapper in config.items()
            ],
        }
    attrs = {name: _ir_value(val, seen) for name, val in state.items()}
    if mapper_config is not None:
        attrs["partition_mapper_config"] = mapper_config
    return {
        "k": "object",
        "cls": cls_path,
        "mro": _mro_paths(cls),
        "attrs": attrs,
        "str": _safe_str(value),
        "custom_str": type(value).__str__ is not object.__str__,
    }


def _ir_asset(value, seen: set[int]):
    from airflow.sdk.definitions.asset import (
        Asset,
        AssetAlias,
        AssetAll,
        AssetAny,
        AssetRef,
        AssetWatcher,
    )

    cls = type(value)
    if isinstance(value, Asset):
        watchers = [
            {
                "k": "object",
                "cls": _class_path(type(w)),
                "attrs": {
                    "name": _ir_value(w.name, seen),
                    "trigger": _ir_trigger(w.trigger, seen),
                },
            }
            for w in value.watchers
        ]
        attrs = {
            "name": _ir_value(value.name, seen),
            "uri": _ir_value(value.uri, seen),
            "group": _ir_value(value.group, seen),
            "extra": _ir_value(value.extra, seen),
            "watchers": {"k": "list", "v": watchers},
            "access_control": _ir_asset_access_control(value.access_control, seen),
        }
        return {"k": "object", "cls": _class_path(cls), "mro": _mro_paths(cls), "attrs": attrs}
    if isinstance(value, AssetWatcher):
        return {
            "k": "object",
            "cls": _class_path(cls),
            "attrs": {"name": _ir_value(value.name, seen), "trigger": _ir_trigger(value.trigger)},
        }
    if isinstance(value, AssetAlias):
        attrs = {"name": _ir_value(value.name, seen), "group": _ir_value(value.group, seen)}
        return {"k": "object", "cls": _class_path(cls), "mro": _mro_paths(cls), "attrs": attrs}
    if isinstance(value, (AssetAll, AssetAny)):
        attrs = {"objects": {"k": "list", "v": [_ir_value(o, seen) for o in value.objects]}}
        return {"k": "object", "cls": _class_path(cls), "mro": _mro_paths(cls), "attrs": attrs}
    if isinstance(value, AssetRef):
        attrs = {name: _ir_value(val, seen) for name, val in _object_state(value).items()}
        dep = getattr(cls, "_dependency_type", None)
        if dep is not None:
            attrs["dependency_type"] = _ir_value(dep)
        return {"k": "object", "cls": _class_path(cls), "mro": _mro_paths(cls), "attrs": attrs}
    return None


def _ir_asset_access_control(value, seen: set[int]):
    if isinstance(value, dict):
        return _ir_value(value, seen)
    attrs = {
        "producer_teams": _ir_value(getattr(value, "producer_teams", []), seen),
        "consumer_teams": _ir_value(getattr(value, "consumer_teams", None), seen),
        "allow_global": _ir_value(getattr(value, "allow_global", True), seen),
    }
    return {"k": "object", "cls": _class_path(value), "attrs": attrs}


def _ir_trigger(trigger, seen: set[int] | None = None):
    classpath, kwargs = trigger.serialize()
    return {
        "k": "trigger",
        "classpath": _ir_value(classpath, seen),
        "kwargs": _ir_value(kwargs, seen),
        "queue": _ir_value(getattr(trigger, "queue", None), seen),
    }


def _ir_deadline(value, seen: set[int]):
    from airflow.sdk.definitions.callback import AsyncCallback, SyncCallback
    from airflow.sdk.definitions.deadline import BaseDeadlineReference, DeadlineAlert

    cls = type(value)
    if isinstance(value, DeadlineAlert):
        attrs = {
            "name": _ir_value(value.name, seen),
            "reference": _ir_value(value.reference, seen),
            "interval": _ir_value(value.interval, seen),
            "callback": _ir_value(value.callback, seen),
        }
        return {"k": "object", "cls": _class_path(cls), "mro": _mro_paths(cls), "attrs": attrs}
    if isinstance(value, BaseDeadlineReference):
        attrs = {name: _ir_value(val, seen) for name, val in _object_state(value).items()}
        module = cls.__module__
        node = {
            "k": "object",
            "cls": _class_path(cls),
            "mro": _mro_paths(cls),
            "attrs": attrs,
            "str": _safe_str(value),
        }
        if module not in _IR_DEADLINE_BUILTIN_MODULES:
            node["opaque"] = _plain_json(value.serialize_reference())
        return node
    if isinstance(value, (AsyncCallback, SyncCallback)):
        attrs = {name: _ir_value(val, seen) for name, val in _object_state(value).items()}
        return {
            "k": "object",
            "cls": _class_path(cls),
            "mro": _mro_paths(cls),
            "version": getattr(cls, "__version__", 0),
            "attrs": attrs,
        }
    return None


def _ir_xcom_arg(value, seen: set[int]):
    from airflow.sdk.definitions.xcom_arg import (
        ConcatXComArg,
        MapXComArg,
        PlainXComArg,
        ZipXComArg,
    )

    if isinstance(value, PlainXComArg):
        return {
            "k": "xcomarg",
            "type": "",
            "task_id": _ir_value(value.operator.task_id, seen),
            "key": _ir_value(value.key, seen),
        }
    if isinstance(value, MapXComArg):
        return {
            "k": "xcomarg",
            "type": "map",
            "arg": _ir_xcom_arg(value.arg, seen),
            "callables": {
                "k": "list",
                "v": [
                    inspect.getsource(c) if callable(c) else _ir_value(c, seen)
                    for c in value.callables
                ],
            },
        }
    if isinstance(value, ZipXComArg):
        node = {
            "k": "xcomarg",
            "type": "zip",
            "args": {"k": "list", "v": [_ir_xcom_arg(a, seen) for a in value.args]},
        }
        try:
            from airflow.sdk.definitions._internal.types import is_arg_set

            if is_arg_set(value.fillvalue):
                node["fillvalue"] = _ir_value(value.fillvalue, seen)
        except Exception:
            pass
        return node
    if isinstance(value, ConcatXComArg):
        return {
            "k": "xcomarg",
            "type": "concat",
            "args": {"k": "list", "v": [_ir_xcom_arg(a, seen) for a in value.args]},
        }
    return None


def _ir_outlet_events(value, seen: set[int]):
    cls_path = _class_path(value)
    cls = type(value)
    if cls.__name__ == "OutletEventAccessors":
        items = [
            [_ir_value(key, seen), _ir_value(accessor, seen)]
            for key, accessor in value._dict.items()
        ]
        return {"k": "outlet_accessors", "cls": cls_path, "items": items}
    if cls.__name__ == "OutletEventAccessor":
        attrs = {
            "key": _ir_value(value.key, seen),
            "extra": _ir_value(value.extra, seen),
            "asset_alias_events": _ir_value(value.asset_alias_events, seen),
        }
        return {"k": "object", "cls": cls_path, "mro": _mro_paths(cls), "attrs": attrs}
    if cls.__name__ == "AssetAliasEvent":
        attrs = {name: _ir_value(val, seen) for name, val in _object_state(value).items()}
        return {"k": "object", "cls": cls_path, "mro": _mro_paths(cls), "attrs": attrs}
    return None


def _ir_value(value, seen: set[int] | None = None):
    if seen is None:
        seen = set()
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, enum.Enum):
        primitive = isinstance(value, (int, str))
        return {
            "k": "enum",
            "v": _ir_value(value.value, seen),
            "primitive": primitive,
            "s": _safe_str(value),
        }
    if isinstance(value, (int, str)):
        return value
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            return {"k": "float", "v": str(value)}
        return value
    if any(base.__name__ in ("ArgNotSet", "SetDuringExecution") for base in type(value).__mro__):
        return {"k": "arg_not_set", "s": _safe_str(value)}
    if isinstance(value, datetime.datetime):
        return {
            "k": "datetime",
            "v": value.timestamp(),
            "iso": value.isoformat(),
            "s": _safe_str(value),
        }
    if isinstance(value, datetime.date):
        return {"k": "date", "v": value.isoformat(), "iso": value.isoformat(), "s": _safe_str(value)}
    if isinstance(value, datetime.time):
        return {"k": "time", "v": value.isoformat(), "iso": value.isoformat(), "s": _safe_str(value)}
    if isinstance(value, datetime.timedelta):
        return {"k": "timedelta", "v": value.total_seconds(), "s": _safe_str(value)}
    if isinstance(value, datetime.tzinfo):
        if hasattr(value, "offset") and type(value).__name__ == "FixedTimezone":
            encoded = "UTC" if value.offset == 0 else value.offset
        elif hasattr(value, "name"):
            encoded = value.name
        elif hasattr(value, "key"):
            encoded = value.key
        else:
            offset = value.utcoffset(None)
            if offset is None:
                raise ValueError(f"DAG timezone should be a pendulum.tz.Timezone, not {value!r}")
            seconds = int(offset.total_seconds())
            encoded = "UTC" if seconds == 0 else seconds
        return {"k": "timezone", "v": encoded, "s": _safe_str(value)}
    if _class_path(type(value)) == "dateutil.relativedelta.relativedelta":
        encoded = {
            key: val for key, val in vars(value).items() if not key.startswith("_") and val
        }
        if value.weekday:
            encoded["weekday"] = (
                [value.weekday.weekday, value.weekday.n]
                if value.weekday.n
                else [value.weekday.weekday]
            )
        return {"k": "relativedelta", "v": encoded, "s": _safe_str(value)}
    if id(value) in seen:
        return {"k": "unknown", "cls": _class_path(value), "reason": "cycle"}
    seen = seen | {id(value)}
    cls = type(value)
    cls_path = _class_path(cls)
    if isinstance(value, dict):
        return {"k": "dict", "v": {str(k): _ir_value(v, seen) for k, v in value.items()}}
    if isinstance(value, list):
        return {"k": "list", "v": [_ir_value(v, seen) for v in value]}
    if cls_path == "airflow.sdk.definitions.taskinstancekey.TaskInstanceKey" or (
        hasattr(value, "_asdict") and cls.__name__ == "TaskInstanceKey"
    ):
        return {
            "k": "object",
            "cls": cls_path,
            "attrs": {str(k): _ir_value(v, seen) for k, v in value._asdict().items()},
        }
    if isinstance(value, tuple):
        return {"k": "tuple", "v": [_ir_value(v, seen) for v in value]}
    if isinstance(value, (set, frozenset)):
        return {
            "k": "set" if isinstance(value, set) else "frozenset",
            "v": [_ir_value(v, seen) for v in value],
        }
    if cls_path == "airflow.sdk.definitions.param.ParamsDict" or hasattr(value, "get_param"):
        return _ir_params(value)
    if cls_path == "airflow.sdk.definitions.param.Param" or (
        cls.__name__ == "Param" and cls.__module__ == "airflow.sdk.definitions.param"
    ):
        attrs = {
            "value": _ir_value(getattr(value, "value", None), seen),
            "description": _ir_value(getattr(value, "description", None), seen),
            "schema": _ir_value(getattr(value, "schema", {}), seen),
            "source": _ir_value(getattr(value, "source", None), seen),
        }
        return {
            "k": "object",
            "cls": cls_path,
            "name": cls.__name__,
            "module": cls.__module__,
            "mro": _mro_paths(cls),
            "attrs": attrs,
        }
    try:
        from airflow.sdk.definitions.asset import BaseAsset

        if isinstance(value, BaseAsset):
            node = _ir_asset(value, seen)
            if node is not None:
                return node
    except Exception:
        pass
    try:
        from airflow.sdk.definitions.deadline import DeadlineAlert

        if isinstance(value, (DeadlineAlert,)):
            return _ir_deadline(value, seen)
    except Exception:
        pass
    try:
        from airflow.sdk.definitions.deadline import BaseDeadlineReference
        from airflow.sdk.definitions.callback import AsyncCallback, SyncCallback

        if isinstance(value, (BaseDeadlineReference, AsyncCallback, SyncCallback)):
            return _ir_deadline(value, seen)
    except Exception:
        pass
    try:
        from airflow.sdk.definitions.xcom_arg import XComArg

        if isinstance(value, XComArg):
            node = _ir_xcom_arg(value, seen)
            if node is not None:
                return node
    except Exception:
        pass
    if hasattr(cls, "EXPAND_INPUT_TYPE"):
        return {
            "k": "expandinput",
            "type": cls.EXPAND_INPUT_TYPE,
            "value": _ir_value(getattr(value, "value", None), seen),
        }
    if cls.__name__ == "MappedArgument" and hasattr(value, "_input"):
        return {
            "k": "mapped_argument",
            "input": _ir_value(value._input, seen),
            "key": _ir_value(value._key, seen),
        }
    if cls.__name__ in ("OutletEventAccessors", "OutletEventAccessor", "AssetAliasEvent"):
        node = _ir_outlet_events(value, seen)
        if node is not None:
            return node
    if cls.__name__ == "V1Pod" and getattr(cls, "__module__", "").startswith("kubernetes."):
        try:
            from kubernetes.client import ApiClient

            return {"k": "pod", "v": ApiClient().sanitize_for_serialization(value)}
        except Exception:
            pass
    if cls.__name__ in ("AssetUniqueKey", "AssetAliasUniqueKey") and getattr(
        cls, "__module__", ""
    ).startswith(("airflow.sdk.", "airflow.serialization.")):
        attrs = {name: _ir_value(val, seen) for name, val in _object_state(value).items()}
        return {"k": "object", "cls": cls_path, "mro": _mro_paths(cls), "attrs": attrs}
    mro = _mro_paths(cls)
    if _has_mro_base(
        cls,
        (
            "airflow.timetables.base.Timetable",
            "airflow.sdk.bases.timetable.BaseTimetable",
        ),
    ) or cls.__module__.startswith(
        ("airflow.timetables.", "airflow.sdk.definitions.timetables.")
    ):
        return _ir_family_object(value, "timetable", seen)
    if _has_mro_base(
        cls,
        (
            "airflow.partition_mappers.base.PartitionMapper",
            "airflow.sdk.definitions.partition_mappers.base.PartitionMapper",
        ),
    ):
        return _ir_family_object(value, "mapper", seen)
    if _has_mro_base(
        cls,
        (
            "airflow.partition_mappers.window.Window",
            "airflow.sdk.definitions.partition_mappers.window.Window",
        ),
    ):
        return _ir_family_object(value, "window", seen)
    if _has_mro_base(
        cls,
        (
            "airflow.partition_mappers.wait_policy.WaitPolicy",
            "airflow.sdk.definitions.partition_mappers.wait_policy.WaitPolicy",
        ),
    ):
        return _ir_family_object(value, "wait_policy", seen)
    if isinstance(value, type):
        return {
            "k": "class",
            "cls": _class_path(value),
            "mro": _mro_paths(value),
            "qname": _qualname(value, use_qualname=True),
            "short": _qualname(value, exclude_module=True),
            "source": _python_source(value),
        }
    if callable(value):
        return {
            "k": "callable",
            "cls": cls_path,
            "qname": _qualname(value, use_qualname=True),
            "short": _qualname(value, exclude_module=True),
            "source": _python_source(value),
        }
    if isinstance(value, (bytes, bytearray)):
        return {"k": "repr", "v": _safe_str(value)}
    if isinstance(value, Exception):
        if isinstance(value, (KeyError, AttributeError)):
            data = {
                "exc_cls_name": cls.__name__,
                "args": [value.args],
                "kwargs": {},
            }
            return {"k": "base_exc", "v": _ir_value(data, seen)}
        if callable(getattr(cls, "serialize", None)):
            try:
                exc_cls_name, args, kwargs = value.serialize()
                data = {"exc_cls_name": exc_cls_name, "args": args, "kwargs": kwargs}
                return {"k": "airflow_exc", "v": _ir_value(data, seen)}
            except Exception:
                pass
    if _has_mro_base(
        cls,
        (
            "airflow.sdk.bases.operator.BaseOperator",
            "airflow.sdk.definitions.dag.DAG",
            "airflow.sdk.definitions.taskgroup.TaskGroup",
        ),
    ):
        return {"k": "unknown", "cls": cls_path, "reason": "nested dag/operator/taskgroup"}
    state = _object_state(value)
    attrs = {}
    for name, val in state.items():
        if name in (
            "dag",
            "current_dag",
            "parent_group",
            "task_group",
            "_dag",
            "task_dict",
            "operator",
            "_log",
        ):
            continue
        attrs[name] = _ir_value(val, seen)
    class_attrs = {}
    for klass in reversed(cls.__mro__):
        for name, val in vars(klass).items():
            if name.startswith("__") and name.endswith("__"):
                continue
            if isinstance(val, (str, int, float, bool)) or val is None:
                class_attrs[name] = val
    return {
        "k": "object",
        "cls": cls_path,
        "name": cls.__name__,
        "module": getattr(cls, "__module__", ""),
        "mro": mro,
        "version": getattr(cls, "__version__", 0),
        "attrs": attrs,
        "class_attrs": class_attrs,
        "str": _safe_str(value),
        "custom_str": type(value).__str__ is not object.__str__
        or type(value).__repr__ is not object.__repr__,
    }


def _ir_operator(op):
    attrs = {}
    for name, value in _object_state(op).items():
        if name in (
            "task_group",
            "_dag",
            "dag",
            "default_args",
            "retry_policy",
            "_BaseOperator__init_kwargs",
            "_BaseOperator__instantiated",
            "_BaseOperator__from_mapped",
            "partial",
        ):
            continue
        attrs[name] = _ir_value(value)
    for name in (
        "task_type",
        "operator_name",
        "task_display_name",
        "_task_module",
        "template_fields",
        "template_ext",
        "template_fields_renderers",
        "ui_color",
        "ui_fgcolor",
        "is_setup",
        "is_teardown",
        "start_trigger_args",
        "start_from_trigger",
        "max_retry_delay",
        "has_on_execute_callback",
        "has_on_failure_callback",
        "has_on_success_callback",
        "has_on_retry_callback",
        "has_on_skipped_callback",
        "has_retry_policy",
        "returns_dag_result",
        "on_failure_fail_dagrun",
        "is_stub",
        "is_mapped",
        "inherits_from_empty_operator",
        "inherits_from_skipmixin",
        "operator_extra_links",
        "params",
        "weight_rule",
        "_is_sensor",
        "python_callable",
        "partial_kwargs",
        "arg_bindings",
        "_expand_input_attr",
        "_disallow_kwargs_override",
        "_operator_name",
        "email",
        "reschedule",
    ):
        try:
            value = getattr(op, name)
        except AttributeError:
            continue
        if name == "operator_extra_links":
            attrs[name] = _ir_operator_links(value)
        elif name == "weight_rule":
            attrs[name] = _ir_weight_rule(value)
        else:
            attrs[name] = _ir_value(value)
    try:
        attrs["_needs_expansion_resolved"] = bool(op.get_needs_expansion())
    except Exception:
        pass
    if getattr(op, "is_mapped", False):
        try:
            attrs["_specified_expand_input"] = _ir_value(op._get_specified_expand_input())
        except Exception:
            pass
    template_rendered = {}
    template_raw = {}
    for field in getattr(op, "template_fields", None) or ():
        try:
            value = getattr(op, field, None)
        except AttributeError:
            value = None
        if value is None:
            continue
        template_rendered[field] = _render_template_field(value, field)
        template_raw[field] = _ir_value(value)
    return {
        "k": "operator",
        "cls": _class_path(op),
        "module": type(op).__module__,
        "name": type(op).__name__,
        "mro": _mro_paths(type(op)),
        "attrs": attrs,
        "template_rendered": template_rendered,
        "template_raw": template_raw,
    }


def _ir_task_group(group):
    if group is None:
        return None
    from airflow.sdk.definitions.taskgroup import TaskGroup

    attrs = {}
    for name in (
        "_group_id",
        "group_display_name",
        "prefix_group_id",
        "tooltip",
        "ui_color",
        "ui_fgcolor",
        "doc_md",
        "upstream_group_ids",
        "downstream_group_ids",
        "upstream_task_ids",
        "downstream_task_ids",
        "max_iterations",
        "has_until",
        "terminal_task_id",
        "gate_task_id",
        "_expand_input",
    ):
        try:
            attrs[name] = _ir_value(getattr(group, name))
        except AttributeError:
            pass
    children = []
    for label, child in group.children.items():
        if isinstance(child, TaskGroup):
            children.append([label, {"k": "taskgroup", "v": _ir_task_group(child)}])
        else:
            pair = child.serialize_for_task_group()
            children.append([label, {"k": "node", "v": _ir_value(pair)}])
    return {
        "k": "taskgroup",
        "cls": _class_path(group),
        "mro": _mro_paths(type(group)),
        "attrs": attrs,
        "children": children,
    }


def dag_ir(dag) -> dict:
    """Neutral IR of an imported Dag (no Airflow serialized schema)."""
    from airflow.settings import DAGS_FOLDER

    attrs = {}
    for name, value in _object_state(dag).items():
        if name in (
            "task_dict",
            "task_group",
            "_log",
            "last_loaded",
            "schedule",
            "template_undefined",
            "user_defined_macros",
            "user_defined_filters",
            "jinja_environment_kwargs",
            "sla_miss_callback",
            "on_success_callback",
            "on_failure_callback",
            "partial",
            "auto_register",
            "template_searchpath",
        ):
            continue
        attrs[name] = _ir_value(value)
    attrs["params"] = _ir_params(getattr(dag, "params", None))
    for name in (
        "dag_id",
        "dag_display_name",
        "timezone",
        "timetable",
        "deadline",
        "edge_info",
        "allowed_run_types",
        "has_on_success_callback",
        "has_on_failure_callback",
    ):
        if name in attrs:
            continue
        try:
            attrs[name] = _ir_value(getattr(dag, name))
        except AttributeError:
            pass
    tasks = [_ir_operator(task) for task in dag.task_dict.values()]
    return {
        "k": "dag",
        "cls": _class_path(dag),
        "attrs": attrs,
        "tasks": tasks,
        "task_group": _ir_task_group(dag.task_group),
        "dags_folder": str(DAGS_FOLDER),
    }


def parse(file: str, bundle_path: str, bundle_name: str, serializer: str = "python") -> dict:
    """Parse one file. Runs in the forked child, after Airflow is already imported."""
    # Docker Desktop bind mounts can briefly report a file replaced by an atomic rename as
    # present but fail to open it; retry only transient lookup/IO errors before the Bag records
    # a spurious read error. Permission/directory errors are real and fail immediately.
    transient_open_errors = {errno.ENOENT, errno.EIO, getattr(errno, "ESTALE", -1)}
    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline:
        try:
            with open(file, "rb"):
                break
        except OSError as exc:
            if exc.errno not in transient_open_errors:
                break
            time.sleep(0.02)
    from airflow.configuration import conf
    from airflow.dag_processing.dagbag import BundleDagBag
    from airflow.models.dag import DagModel  # noqa: F401  (registers the DagModel mapper)
    from airflow.sdk.execution_time.task_runner import check_xcom_backend_supports_loops

    dag_serialization = None
    if serializer != "rust":
        from airflow.serialization.serialized_objects import DagSerialization

        dag_serialization = DagSerialization

    # `_parse_file` (`processor.py:203`): the process runs client-side user code.
    os.environ["_AIRFLOW_PROCESS_CONTEXT"] = "client"

    from airflow.utils.dag_version_inflation_checker import check_dag_file_stability

    stability = check_dag_file_stability(file)

    started = time.monotonic()
    bag = BundleDagBag(
        dag_folder=file,
        bundle_path=bundle_path,
        bundle_name=bundle_name,
        load_op_links=False,
    )

    dags = []
    import_errors = dict(bag.import_errors)
    for dag in bag.dags.values():
        try:
            check_xcom_backend_supports_loops(dag)
            source = bag.dag_source_codes.get(dag.dag_id)
            entry = {
                "dag_id": dag.dag_id,
                "source_code": source.source_code if source is not None else None,
                "language": source.language if source is not None else None,
            }
            if serializer == "rust":
                entry["ir"] = dag_ir(dag)
            else:
                entry["data"] = dag_serialization.to_dict(dag)
            dags.append(entry)
        except Exception:
            depth = conf.getint("core", "dagbag_import_error_traceback_depth", fallback=None)
            import_errors[dag.relative_fileloc or dag.fileloc] = traceback.format_exc(limit=-depth)

    try:
        source_code = Path(file).read_text(errors="replace") if file.endswith(".py") else None
    except OSError:
        source_code = None
    result = {
        "fileloc": file,
        "relative": str(Path(file).relative_to(bundle_path)),
        "bundle_name": bundle_name,
        "source_code": source_code,
        "parsed_definitions": list(bag.parsed_definitions),
        "dags": dags,
        "import_errors": import_errors,
        "warnings": [
            # The stability checker's warnings come first (`processor.py:266-273`).
            *stability.get_formatted_warnings(list(bag.dags)),
            *(
                {
                    "dag_id": warning.dag_id,
                    "warning_type": warning.warning_type,
                    "message": warning.message,
                }
                for warning in bag.dag_warnings
                if warning.dag_id in {entry["dag_id"] for entry in dags}
            ),
        ],
    }
    result["duration"] = time.monotonic() - started
    return result


def _parse_time(value):
    import pendulum

    if value is None:
        return None
    return pendulum.parse(value)


def _restriction_from_data(dag: dict):
    """`SerializedDAG._time_restriction` without deserializing the DAG/tasks."""
    from airflow.timetables.base import TimeRestriction

    def timestamp(value):
        import pendulum

        return pendulum.from_timestamp(float(value), tz="UTC") if value is not None else None

    dag_start = timestamp(dag.get("start_date"))
    dag_end = timestamp(dag.get("end_date"))
    tasks = dag.get("tasks") or []
    starts = []
    ends = []
    for task in tasks:
        task = task.get("__var", task)
        start = timestamp(task.get("start_date")) or dag_start
        end = timestamp(task.get("end_date")) or dag_end
        if start is not None:
            starts.append(start)
        if end is not None:
            ends.append(end)
    if dag_start is not None:
        starts.append(dag_start)
    earliest = min(starts) if starts else None
    latest = dag_end
    if len(ends) == len(tasks):
        if dag_end is not None:
            ends.append(dag_end)
        if ends:
            latest = max(ends)
    return TimeRestriction(earliest, latest, bool(dag.get("catchup", True)))


def next_run(data: dict, reference_run: dict | None, restriction: dict | None = None) -> dict | None:
    """Second round of `_parse_file`: the timetable turns the reference run into the next slot.

    Runs only for custom/plugin timetable classpaths. Mirrors
    `DagModel.calculate_dagrun_date_fields` (`models/dag.py:851-895`) and
    `Dag.next_dagrun_info` (`serialization/definitions/dag.py:458-503`) without deserializing
    the full DAG: decode the timetable class, rebuild `TimeRestriction`, and call
    `next_dagrun_info_v2`.
    """
    from types import SimpleNamespace

    from airflow.serialization.decoders import decode_timetable
    from airflow.timetables.base import TimeRestriction

    timetable = decode_timetable(data["dag"]["timetable"])
    last_run_info = None
    if reference_run:
        reference = SimpleNamespace(**reference_run)
        for field in ("run_after", "data_interval_start", "data_interval_end", "logical_date", "partition_date"):
            value = getattr(reference, field, None)
            if value:
                setattr(reference, field, _parse_time(value))
        last_run_info = timetable.run_info_from_dag_run(dag_run=reference)
    if restriction is not None:
        restriction = TimeRestriction(
            earliest=_parse_time(restriction.get("earliest")),
            latest=_parse_time(restriction.get("latest")),
            catchup=bool(restriction.get("catchup", True)),
        )
    else:
        restriction = _restriction_from_data(data["dag"])
    try:
        info = timetable.next_dagrun_info_v2(last_dagrun_info=last_run_info, restriction=restriction)
    except Exception:
        # `SerializedDAG.next_dagrun_info` logs and returns None on timetable errors.
        info = None
    if info is None:
        return None
    interval = info.data_interval
    return {
        "next_dagrun": info.logical_date.isoformat() if info.logical_date else None,
        "next_dagrun_data_interval_start": interval.start.isoformat() if interval else None,
        "next_dagrun_data_interval_end": interval.end.isoformat() if interval else None,
        "next_dagrun_create_after": info.run_after.isoformat() if info.run_after else None,
        "next_dagrun_partition_key": info.partition_key,
        "next_dagrun_partition_date": info.partition_date.isoformat() if info.partition_date else None,
    }


def _has_custom_importers(name: str) -> bool:
    """Whether `DagImporterRegistry.from_config(name)` can differ from the built-in importers."""
    from airflow.configuration import conf

    try:
        if conf.getjson("dag_processor", "dag_importer_configs", fallback=None):
            return True
        if conf.getjson("sdk", "coordinators", fallback={}):
            return True
        bundle_config_list = conf.getjson(
            "dag_processor", "dag_bundle_config_list", fallback=None
        )
    except Exception:
        # An unreadable importer configuration fails listing per bundle, not spec discovery.
        return True
    if isinstance(bundle_config_list, list):
        for item in bundle_config_list:
            if isinstance(item, dict) and item.get("name") == name and item.get("importers"):
                return True
    return False


@contextlib.contextmanager
def _manager_context():
    """The reference's manager runs as "server", so a bundle can read its connection from the
    database (`DagFileProcessorManager.prepare_process_context`). Restored on exit: user code
    stays out of it.
    """
    previous = os.environ.get("_AIRFLOW_PROCESS_CONTEXT")
    os.environ["_AIRFLOW_PROCESS_CONTEXT"] = "server"
    try:
        yield
    finally:
        if previous is None:
            del os.environ["_AIRFLOW_PROCESS_CONTEXT"]
        else:
            os.environ["_AIRFLOW_PROCESS_CONTEXT"] = previous


@_manager_context()
def bundles() -> list[dict]:
    """The bundle specs the manager must persist, including the example bundles Airflow injects.

    Mirrors `DagBundlesManager.parse_config` -> `_load_bundle_config_snapshot`
    (`dag_processing/bundles/manager.py:113-128,160-249`): the configured list plus, with
    `[core] load_examples`, the core `example_dags` folder and every provider's `example_dags`.
    """
    from airflow.dag_processing.bundles.manager import (
        DagBundlesManager,
        _is_safe_bundle_url,
        _sign_bundle_url,
    )

    manager = DagBundlesManager()
    specs = []
    for name, config in manager._bundle_config.items():
        bundle_class = config.bundle_class
        # The class may need its connection at construction time (GitHook): one broken bundle
        # must not hide the others. Its refresh then reports the error and keeps the last copy.
        try:
            bundle = manager.get_bundle(name)
            path = str(bundle.path)
            refresh_interval = float(bundle.refresh_interval)
            supports_versioning = bool(bundle.supports_versioning)
        except Exception:
            print(f"bundle {name}: {traceback.format_exc()}", file=sys.stderr)
            path = ""
            refresh_interval = None
            supports_versioning = bool(getattr(bundle_class, "supports_versioning", False))
        # `sync_bundles_to_db` (`manager.py:367-398`); left out on failure, so the sync keeps
        # what is stored.
        url_template = None
        try:
            bundle = manager.get_bundle(name)
            template = bundle.view_url_template()
            params = json.loads(json.dumps(manager._extract_template_params(bundle)))
            if template:
                template = _sign_bundle_url(template, name) if _is_safe_bundle_url(template) else None
            url_template = {"signed": template, "params": params}
        except Exception:
            print(f"bundle {name} view url: {traceback.format_exc()}", file=sys.stderr)
        specs.append(
            {
                "name": name,
                "url_template": url_template,
                "classpath": f"{bundle_class.__module__}.{bundle_class.__qualname__}",
                "kwargs": dict(config.kwargs),
                "path": path,
                "custom_importers": _has_custom_importers(name),
                "refresh_interval": refresh_interval,
                "supports_versioning": supports_versioning,
            }
        )
    return specs


_BUNDLE_CACHE: dict[tuple[str, str | None], object] = {}


def _cached_bundle(name: str, version: str | None = None, version_data: dict | None = None):
    """One bundle instance per (name, version) for the life of this child.

    Keeping the instance is what makes a refresh cheap: the Git repo object, the S3 hook and
    the initialized working copy survive between calls instead of being rebuilt each time.
    """
    from airflow.dag_processing.bundles.manager import DagBundlesManager

    key = (name, version)
    if key not in _BUNDLE_CACHE:
        _BUNDLE_CACHE[key] = DagBundlesManager().get_bundle(
            name=name, version=version, version_data=version_data
        )
    return _BUNDLE_CACHE[key]


def _clear_interrupted_bundle_state(bundle) -> None:
    """Remove git lock files a killed process left behind in the tracking copy.

    Git checks for ``index.lock`` by existence, not by flock, so a killed checkout blocks every
    later one. Only lock files inside a git directory are touched: a ``poetry.lock`` or
    ``uv.lock`` of the user in the working copy is not Git's. ``versions/`` is skipped: those
    copies belong to tasks and their locks are held by live processes. The same flock
    ``BaseDagBundle.lock()`` takes is held while clearing, so a live git of another processor or
    task is never disturbed. GitPython already drops and re-clones a half-written repository;
    this handles only the lock files it does not.
    """
    import fcntl

    from airflow.dag_processing.bundles.base import get_bundle_storage_root_path

    lock_dir = get_bundle_storage_root_path() / "_locks"
    lock_dir.mkdir(parents=True, exist_ok=True)
    with open(lock_dir / f"{bundle.name}.lock", "w") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        try:
            base = Path(bundle.base_dir)
            if not base.exists():
                return
            for root, dirs, files in os.walk(base):
                dirs[:] = [directory for directory in dirs if directory != "versions"]
                is_git = os.path.basename(root) == ".git" or (
                    "HEAD" in files and "objects" in dirs and "refs" in dirs
                )
                if not is_git:
                    continue
                for file in files:
                    if file.endswith(".lock"):
                        try:
                            os.remove(os.path.join(root, file))
                        except OSError:
                            pass
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def _ensure_bundle(bundle) -> None:
    if not bundle.is_initialized:
        bundle.initialize()
    else:
        bundle.refresh()


@_manager_context()
def bundle_refresh(bundle_name: str, recover: bool = False) -> dict:
    """Initialize or refresh one configured bundle and report its path and version.

    ``recover`` is set by the manager on its first call for this bundle (a crash of an earlier
    process may have left git locks) and after a killed call (a timeout). Only if the bundle
    then fails are the leftover locks cleared and the bundle rebuilt once.
    """
    from airflow.dag_processing.bundles.base import unpack_bundle_version

    bundle = _cached_bundle(bundle_name)
    try:
        _ensure_bundle(bundle)
    except BaseException:
        if not recover:
            raise
        print(f"bundle {bundle_name}: clearing leftover git locks after a failed call", file=sys.stderr)
        _clear_interrupted_bundle_state(bundle)
        _BUNDLE_CACHE.pop((bundle_name, None), None)
        bundle = _cached_bundle(bundle_name)
        _ensure_bundle(bundle)
    version, version_data = unpack_bundle_version(bundle.get_current_version(), bundle)
    return {
        "path": str(bundle.path),
        "version": version,
        "version_data": version_data,
        "supports_versioning": bool(bundle.supports_versioning),
        "refresh_interval": float(bundle.refresh_interval),
    }


def list_bundle_definitions(bundle_name: str, root: str, safe_mode: bool = True) -> list[dict]:
    """List one bundle the way `DagFileProcessorManager._find_files_in_bundle` does.

    Runs in a fork child because `DagImporterRegistry.from_config` imports user importers. Returns
    the parse units (the enclosing file, as relative path) with their definition locations.
    """
    from collections import defaultdict

    from airflow.dag_processing.bundles.local import LocalDagBundle
    from airflow.sdk.importers import DagImportError, get_importer_registry
    from airflow.utils.file import find_enclosing_file

    bundle_path = Path(root)
    bundle = LocalDagBundle(name=bundle_name, path=root)
    registry = get_importer_registry(bundle_name)
    definition_locs: defaultdict[str, set[str]] = defaultdict(set)
    for _importer, item in registry.list_dag_definitions(bundle, safe_mode=safe_mode):
        if isinstance(item, DagImportError):
            rel_fileloc = os.path.relpath(bundle_path / item.source_reference, bundle_path)
        else:
            rel_fileloc = item.get_relative_loc(bundle_path)
        loc = Path(os.path.normpath(bundle_path / rel_fileloc))
        if not loc.is_relative_to(bundle_path):
            continue
        path = find_enclosing_file(loc)
        if path is None or not path.is_relative_to(bundle_path):
            continue
        definition_locs[str(path.relative_to(bundle_path))].add(rel_fileloc)
    return [
        {"file": relative, "definitions": sorted(locs)}
        for relative, locs in sorted(definition_locs.items())
    ]


def discover(root: str) -> list[str]:
    """The files a bundle contributes, by the reference's own name rules.

    `find_file_dag_definitions` (`task-sdk/.../importers/base.py:327-378`) decides by suffix,
    `.airflowignore` and the `.py`/`.pyc` pairing; the Python importer then drops files without the
    Airflow/DAG markers (`python_importer.py:143-171`, `dag_file.py:75-101`).
    """
    from airflow.configuration import conf
    from airflow.sdk.importers.base import find_file_dag_definitions
    from airflow.sdk.importers.python_importer import might_contain_dag

    safe_mode = conf.getboolean("core", "dag_discovery_safe_mode", fallback=True)
    files = []
    for definition in find_file_dag_definitions(Path(root), [".py", ".pyc"]):
        try:
            if not might_contain_dag(definition, safe_mode=safe_mode, conf=conf):
                continue
        except Exception:
            # `PythonDagImporter.list_dag_definitions` yields a `DagImportError` for an
            # unreadable file; keep it listed so the parse child records that file's error while
            # the rest of the bundle proceeds.
            pass
        files.append(str(definition.path.relative_to(root)))
    return files


def write_json(path: str, payload: dict) -> None:
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle)
        handle.write("\n")


def _open_manifest(manifest: str):
    """Open a manifest written on the host side of a bind mount.

    Docker Desktop can take a moment to propagate a freshly created round directory; retry a
    missing manifest briefly instead of failing an otherwise idle worker request.
    """
    deadline = time.monotonic() + 2.0
    while True:
        try:
            return open(manifest, encoding="utf-8")
        except FileNotFoundError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.02)


def fork_next_runs(manifest: str, out_dir: str, timeout: float | None = None) -> int:
    """One child per plugin-timetable DAG document: the built-ins are computed in Rust."""
    import airflow  # noqa: F401

    parent = os.getpid()
    with _open_manifest(manifest) as handle:
        entries = json.load(handle)
    os.makedirs(out_dir, exist_ok=True)
    for index, entry in enumerate(entries):
        pid = os.fork()
        if pid == 0:
            _child_lifeline(parent)
            try:
                payload = {
                    "dag_id": entry["dag_id"],
                    "next": next_run(
                        entry["data"], entry.get("reference_run"), entry.get("restriction")
                    ),
                }
            except BaseException:
                payload = {"dag_id": entry.get("dag_id"), "error": traceback.format_exc()}
            write_json(os.path.join(out_dir, f"{index}.json"), payload)
            os._exit(0)
        status, timed_out = _wait_child(pid, timeout)
        if timed_out:
            payload = {"dag_id": entry.get("dag_id"), "error": f"timed out after {timeout}s"}
            write_json(os.path.join(out_dir, f"{index}.json"), payload)
            print(f"child {index} ({entry.get('dag_id')}) killed after {timeout}s", file=sys.stderr)
        elif status != 0:
            print(f"child {index} ({entry.get('dag_id')}) exited with {status}", file=sys.stderr)
    return 0


def _pre_import(file: str) -> None:
    """Import a file's `airflow.*` modules in the parent, so every fork inherits them."""
    import logging

    from airflow.dag_processing.processor import _pre_import_airflow_modules

    _pre_import_airflow_modules(file, logging.getLogger(__name__))


def fork_batch(
    manifest: str, out_dir: str, timeout: float | None = None, serializer: str | None = None
) -> int:
    """`parsing_processes` equivalent: one warmed interpreter, one `fork()` per file."""
    import airflow  # noqa: F401  (warm the imports the children inherit)
    import airflow.dag_processing.bundles.local  # noqa: F401
    import airflow.example_dags  # noqa: F401

    parent = os.getpid()
    with _open_manifest(manifest) as handle:
        entries = json.load(handle)
    os.makedirs(out_dir, exist_ok=True)
    failures = 0
    for index, entry in enumerate(entries):
        _pre_import(entry.get("file", ""))
        pid = os.fork()
        if pid == 0:
            _child_lifeline(parent)
            try:
                entry = dict(entry)
                entry.setdefault(
                    "serializer",
                    serializer or os.environ.get("RUST_DAGPROC_SERIALIZER", "python"),
                )
                payload = parse(**entry)
            except BaseException:
                payload = {"fileloc": entry.get("file"), "error": traceback.format_exc()}
            write_json(os.path.join(out_dir, f"{index}.json"), payload)
            os._exit(0)
        status, timed_out = _wait_child(pid, timeout)
        if timed_out:
            write_json(
                os.path.join(out_dir, f"{index}.json"), _timeout_result(entry, float(timeout))
            )
            print(f"child {index} ({entry.get('file')}) killed after {timeout}s", file=sys.stderr)
        elif status != 0:
            failures += 1
            print(f"child {index} ({entry.get('file')}) exited with {status}", file=sys.stderr)
    return failures


def _callback_env():
    import airflow  # noqa: F401  (warm the imports)
    import airflow.dag_processing.bundles.local  # noqa: F401
    import structlog
    from airflow.callbacks.callback_requests import DagCallbackRequest, EmailRequest, TaskCallbackRequest
    from airflow.dag_processing.dagbag import BundleDagBag
    from airflow.dag_processing.processor import _execute_callbacks

    classes = {
        "DagCallbackRequest": DagCallbackRequest,
        "TaskCallbackRequest": TaskCallbackRequest,
        "EmailRequest": EmailRequest,
    }
    return BundleDagBag, _execute_callbacks, classes, structlog.get_logger()


def _callback_payload(entry: dict, env) -> dict:
    """Run one callback group. The reference's own `_execute_callbacks` does the context
    reconstruction and per-request error handling (`dag_processing/processor.py:343-470`);
    this only rebuilds the bag and the request objects from the DB payload.
    """
    BundleDagBag, execute_callbacks, classes, log = env
    try:
        file, bundle_path = entry["file"], entry["bundle_path"]
        if entry.get("bundle_version") is not None:
            # A pinned run's callbacks run the code of its version (`prepare_callback_bundle`).
            from airflow.dag_processing.bundles.manager import DagBundlesManager

            with _manager_context():
                bundle = DagBundlesManager().get_bundle(
                    name=entry["bundle_name"],
                    version=entry["bundle_version"],
                    version_data=entry.get("version_data"),
                )
                if bundle.supports_versioning:
                    bundle.initialize()
                    bundle_path = str(bundle.path)
                    file = f"{bundle_path}/{entry['filepath']}"
        bag = BundleDagBag(
            dag_folder=file,
            bundle_path=bundle_path,
            bundle_name=entry["bundle_name"],
            load_op_links=False,
        )
        requests = [
            classes[item["req_class"]].from_json(item["req_data"])
            for item in entry["requests"]
        ]
        execute_callbacks(bag, requests, log)
        return {"file": entry["file"], "count": len(requests)}
    except BaseException:
        return {"file": entry.get("file"), "error": traceback.format_exc()}


def fork_callbacks(manifest: str, out_dir: str) -> int:
    """Run the callback requests the manager claimed, one `DagFileProcessor`-shaped bag per file."""
    env = _callback_env()
    with _open_manifest(manifest) as handle:
        entries = json.load(handle)
    os.makedirs(out_dir, exist_ok=True)
    for index, entry in enumerate(entries):
        write_json(os.path.join(out_dir, f"{index}.json"), _callback_payload(entry, env))
    return 0


def fork_callbacks_isolated(manifest: str, out_dir: str, timeout: float | None = None) -> int:
    """Pool-mode callbacks: one fork per file so user callback code stays isolated."""
    env = _callback_env()
    parent = os.getpid()
    with _open_manifest(manifest) as handle:
        entries = json.load(handle)
    os.makedirs(out_dir, exist_ok=True)
    failures = 0
    for index, entry in enumerate(entries):
        pid = os.fork()
        if pid == 0:
            _child_lifeline(parent)
            try:
                payload = _callback_payload(entry, env)
                write_json(os.path.join(out_dir, f"{index}.json"), payload)
            except BaseException:
                payload = {"file": entry.get("file"), "error": traceback.format_exc()}
                try:
                    write_json(os.path.join(out_dir, f"{index}.json"), payload)
                except BaseException:
                    pass
            os._exit(0)
        status, timed_out = _wait_child(pid, timeout)
        if timed_out:
            payload = {"file": entry.get("file"), "error": f"timed out after {timeout}s"}
            write_json(os.path.join(out_dir, f"{index}.json"), payload)
            print(f"child {index} ({entry.get('file')}) killed after {timeout}s", file=sys.stderr)
        elif status != 0:
            failures += 1
            print(f"child {index} ({entry.get('file')}) exited with {status}", file=sys.stderr)
    return failures


class _Job:
    """One pool request running in its own fork child; the reply comes back through a pipe."""

    def __init__(self, work, request_id, timeout: float | None, on_timeout, on_lost=None):
        read_fd, write_fd = os.pipe()
        parent = os.getpid()
        pid = os.fork()
        if pid == 0:
            os.close(read_fd)
            _child_lifeline(parent)
            # User code must not read the requests of other files from the parent's stdin.
            os.dup2(os.open(os.devnull, os.O_RDONLY), 0)
            try:
                data = work()
                with os.fdopen(write_fd, "wb") as handle:
                    handle.write(data)
            finally:
                os._exit(0)
        os.close(write_fd)
        self.pid, self.fd, self.id = pid, read_fd, request_id
        self.on_timeout, self.on_lost = on_timeout, on_lost
        self.deadline = time.monotonic() + timeout if timeout and timeout > 0 else None
        self.chunks: list[bytes] = []
        self.eof = False

    def read(self) -> None:
        chunk = os.read(self.fd, 1 << 20)
        if chunk:
            self.chunks.append(chunk)
        else:
            self.eof = True

    def poll(self) -> str | None:
        """The reply line once the child has ended or passed its deadline, else None."""
        done, status = os.waitpid(self.pid, os.WNOHANG)
        if done:
            # Drain only what is already there: a grandchild of the Dag could still hold
            # the write end open, and waiting for EOF would hang on it.
            while not self.eof and select.select([self.fd], [], [], 0)[0]:
                self.read()
            data = b"".join(self.chunks)
            if status != 0 or not data:
                response = (
                    self.on_lost(status)
                    if self.on_lost
                    else {"ok": False, "error": f"child exited with status {status} and no result"}
                )
            else:
                response = None
        elif self.deadline is not None and time.monotonic() >= self.deadline:
            self.kill()
            os.waitpid(self.pid, 0)
            response = self.on_timeout()
        else:
            return None
        os.close(self.fd)
        if response is None:
            body = data.decode()
        else:
            body = json.dumps(response)
        if self.id is not None:
            # The child's bytes are forwarded verbatim: only the id is spliced in front.
            body = f'{{"id": {json.dumps(self.id)}, ' + body[1:]
        return body + "\n"

    def kill(self) -> None:
        try:
            os.kill(self.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass


def _reply_bytes(fn) -> bytes:
    """Run `fn` in a job child and encode its outcome as a reply object."""
    try:
        return json.dumps({"ok": True, "result": fn()}).encode()
    except BaseException:
        # A result that cannot be encoded must still reach the manager as a real error.
        return json.dumps({"ok": False, "error": traceback.format_exc()}).encode()


def _parse_job(entry: dict, request_id, timeout: float | None) -> _Job:
    """One file: pre-import in this parent, then parse in a fork child."""
    file = entry.get("file", "")
    bundle_path = entry.get("bundle_path", "")
    bundle_name = entry.get("bundle_name", "")
    serializer = entry.get("serializer") or os.environ.get("RUST_DAGPROC_SERIALIZER", "python")
    _pre_import(file)

    def work() -> bytes:
        try:
            payload = parse(file, bundle_path, bundle_name, serializer)
            return json.dumps({"ok": True, "result": payload}).encode()
        except BaseException:
            # Reported as this file's error, not as a failed request.
            payload = {"fileloc": file, "error": traceback.format_exc()}
            return json.dumps({"ok": True, "result": payload}).encode()

    def lost(status: int) -> dict:
        error = f"parse child for {file!r} exited with status {status} and no result"
        return {"ok": True, "result": {"fileloc": file, "error": error}}

    return _Job(
        work,
        request_id,
        timeout,
        lambda: {"ok": True, "result": _timeout_result(entry, timeout)},
        lost,
    )


def _start_job(request: dict) -> _Job:
    """Fork the child that answers one request. Every user Dag/plugin path runs in it."""
    mode = request["mode"]
    timeout = float(request.get("timeout") or 0.0)
    guard = float(request.get("guard") or timeout)
    file_timeout = timeout if timeout > 0 else None
    request_id = request.get("id")
    if mode in ("parse", "priority") and "manifest" not in request:
        return _parse_job(request, request_id, file_timeout)

    def manifest(run) -> bytes:
        try:
            args = (request["manifest"], request["out_dir"], file_timeout)
            return json.dumps({"ok": True, "failures": run(*args)}).encode()
        except BaseException:
            return json.dumps({"ok": False, "error": traceback.format_exc()}).encode()

    def listing() -> list[dict]:
        return list_bundle_definitions(
            request["bundle_name"], request["root"], bool(request.get("safe_mode", True))
        )

    if mode == "bundles":
        work = lambda: _reply_bytes(bundles)
    elif mode == "list_definitions" or (mode == "discover" and "bundle_name" in request):
        work = lambda: _reply_bytes(listing)
    elif mode == "discover":
        work = lambda: _reply_bytes(lambda: discover(request["root"]))
    elif mode in ("parse", "priority"):
        work = lambda: manifest(fork_batch)
    elif mode == "next-runs":
        work = lambda: manifest(fork_next_runs)
    elif mode == "callbacks":
        work = lambda: manifest(fork_callbacks_isolated)
    else:
        raise ValueError(f"unknown pool mode {mode!r}")
    # A manifest has its own per-file timeouts: the whole job only gets the guard.
    return _Job(
        work, request_id, guard, lambda: {"ok": False, "error": f"{mode} timed out after {guard}s"}
    )


def _preload_pool() -> None:
    """Import the Airflow internals every request inherits, once, before accepting work."""
    import airflow  # noqa: F401
    import airflow.dag_processing.bundles.local  # noqa: F401
    import airflow.dag_processing.processor  # noqa: F401
    import airflow.example_dags  # noqa: F401
    from airflow.configuration import conf  # noqa: F401
    from airflow.dag_processing.bundles.manager import DagBundlesManager  # noqa: F401
    from airflow.dag_processing.dagbag import BundleDagBag  # noqa: F401
    from airflow.models.dag import DagModel  # noqa: F401
    from airflow.sdk.execution_time.task_runner import check_xcom_backend_supports_loops  # noqa: F401
    from airflow.sdk.importers.base import find_file_dag_definitions  # noqa: F401
    from airflow.sdk.importers.python_importer import might_contain_dag  # noqa: F401
    from airflow.serialization.serialized_objects import DagSerialization  # noqa: F401
    from airflow.utils.dag_version_inflation_checker import check_dag_file_stability  # noqa: F401


def run_pool() -> int:
    """Long-lived parent: read JSON requests on stdin, answer one JSON line each on stdout.

    Every request is a fork child, so as many run at once as the manager has sent; a reply
    carries the request's `id`. One parent means one copy of Airflow and of the pre-imported
    modules, shared copy-on-write by all children, like `DagFileProcessorManager`.

    fd 1 is moved to a private protocol handle and replaced with stderr, so a forked Dag that
    prints cannot corrupt the protocol. This parent only loads Airflow internals; it never
    imports user Dag code. `bundle-refresh` is the one mode that runs in the parent itself.
    """
    protocol = os.fdopen(os.dup(1), "w", encoding="utf-8")
    os.dup2(2, 1)
    signal.signal(signal.SIGALRM, _terminate)
    signal.signal(signal.SIGTERM, _terminate)
    signal.signal(signal.SIGINT, _terminate)
    _preload_pool()
    # `DagFileProcessorManager` does the same: a child's collector must not dirty inherited pages.
    gc.freeze()
    # One ready line tells the Rust manager this worker can parse. A worker that ends before
    # it (broken environment, no memory) could not start at all: that is not a file failure.
    protocol.write(json.dumps({"ok": True, "ready": True}) + "\n")
    protocol.flush()

    def send(line: str) -> None:
        protocol.write(line)
        protocol.flush()

    jobs: dict[int, _Job] = {}
    buffered = b""
    closing = False
    while jobs or not closing:
        watched = [fd for fd, job in jobs.items() if not job.eof]
        if not closing:
            watched.append(0)
        ready = select.select(watched, [], [], 0.01 if jobs else None)[0]
        for fd in ready:
            if fd != 0:
                jobs[fd].read()
                continue
            chunk = os.read(0, 1 << 16)
            closing = not chunk
            *lines, buffered = (buffered + chunk).split(b"\n")
            for line in filter(bytes.strip, lines):
                request = None
                try:
                    request = json.loads(line)
                    mode = request["mode"]
                    if mode == "shutdown":
                        closing = True
                        break
                    # Guards this parent while it imports for the request.
                    guard = float(request.get("guard") or request.get("timeout") or 0.0)
                    if guard > 0:
                        signal.setitimer(signal.ITIMER_REAL, guard + 1.0)
                    if mode == "bundle-refresh":
                        # Runs in this process, not a fork: the bundle instance (Git repo, S3
                        # hook, working copy) is the cache the next call reuses.
                        result = bundle_refresh(
                            request["bundle_name"], bool(request.get("recover"))
                        )
                        reply = {"ok": True, "id": request.get("id"), "result": result}
                        send(json.dumps(reply) + "\n")
                    else:
                        job = _start_job(request)
                        jobs[job.fd] = job
                except BaseException:
                    reply = {"ok": False, "error": traceback.format_exc()}
                    if isinstance(request, dict) and request.get("id") is not None:
                        reply["id"] = request["id"]
                    send(json.dumps(reply) + "\n")
                finally:
                    signal.setitimer(signal.ITIMER_REAL, 0)
        for fd, job in list(jobs.items()):
            line = job.poll()
            if line is not None:
                del jobs[fd]
                send(line)
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--file")
    parser.add_argument("--bundle-path")
    parser.add_argument("--bundle-name")
    parser.add_argument("--manifest")
    parser.add_argument("--out-dir")
    parser.add_argument("--next-runs", action="store_true")
    parser.add_argument("--callbacks", action="store_true")
    parser.add_argument("--bundles", action="store_true")
    parser.add_argument("--discover")
    parser.add_argument("--pool", action="store_true")
    parser.add_argument("--serializer", choices=("python", "rust"))
    args = parser.parse_args()

    if args.pool:
        return run_pool()
    if args.discover:
        json.dump(discover(args.discover), sys.stdout)
        sys.stdout.write("\n")
        return 0
    if args.bundles:
        json.dump(bundles(), sys.stdout)
        sys.stdout.write("\n")
        return 0
    if args.manifest and args.callbacks:
        return fork_callbacks(args.manifest, args.out_dir or "/tmp/dagproc-callbacks")
    if args.manifest and args.next_runs:
        return fork_next_runs(args.manifest, args.out_dir or "/tmp/dagproc-next")
    if args.manifest:
        return fork_batch(
            args.manifest, args.out_dir or "/tmp/dagproc-out", serializer=args.serializer
        )
    if not (args.file and args.bundle_path and args.bundle_name):
        parser.error("--file/--bundle-path/--bundle-name or --manifest/--out-dir are required")
    serializer = args.serializer or os.environ.get("RUST_DAGPROC_SERIALIZER", "python")
    json.dump(parse(args.file, args.bundle_path, args.bundle_name, serializer), sys.stdout)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
