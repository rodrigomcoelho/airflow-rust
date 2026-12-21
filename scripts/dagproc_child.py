#!/usr/bin/env python3
"""Parse one DAG file with the reference's own code and report what the manager stores.

This is the parse child of the native dag-processor (ADR-036): Rust decides which file, when, and
what to do with the result; this process turns a file into `DagSerialization.to_dict` payloads,
import errors and warnings. It mirrors `dag_processing/processor.py:230-305` (`_parse_file` +
`_serialize_dags`), including the stability check and the XCom-backend guard.

Two modes:

    dagproc_child.py --file F --bundle-path P --bundle-name N
        print one JSON object on stdout.

    dagproc_child.py --manifest M --out-dir D
        import Airflow once, then `fork()` per entry (one file per child, like the reference) and
        write `D/<index>.json`. Nothing is printed by the children.

The document is the inner `serialized_dag.data` object, not the `LazyDeserializedDAG` wrapper.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import traceback
from pathlib import Path


def parse(file: str, bundle_path: str, bundle_name: str) -> dict:
    """Parse one file. Runs in the forked child, after Airflow is already imported."""
    from airflow.configuration import conf
    from airflow.dag_processing.dagbag import BundleDagBag
    from airflow.models.dag import DagModel  # noqa: F401  (registers the DagModel mapper)
    from airflow.sdk.execution_time.task_runner import check_xcom_backend_supports_loops
    from airflow.serialization.serialized_objects import DagSerialization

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
            dags.append({"dag_id": dag.dag_id, "data": DagSerialization.to_dict(dag)})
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


def bundles() -> list[dict]:
    """The bundle specs the manager must persist, including the example bundles Airflow injects.

    Mirrors `DagBundlesManager.parse_config` -> `_load_bundle_config_snapshot`
    (`dag_processing/bundles/manager.py:113-128,160-249`): the configured list plus, with
    `[core] load_examples`, the core `example_dags` folder and every provider's `example_dags`.
    """
    from airflow.dag_processing.bundles.manager import DagBundlesManager

    manager = DagBundlesManager()
    specs = []
    for name, config in manager._bundle_config.items():
        bundle_class = config.bundle_class
        specs.append(
            {
                "name": name,
                "classpath": f"{bundle_class.__module__}.{bundle_class.__qualname__}",
                "kwargs": dict(config.kwargs),
                "path": str(manager.get_bundle(name).path),
            }
        )
    return specs


def discover(root: str) -> list[str]:
    """The files a bundle contributes, by the reference's own name rules.

    `find_file_dag_definitions` (`task-sdk/.../importers/base.py:327-378`) decides by suffix,
    `.airflowignore` and the `.py`/`.pyc` pairing; the Python importer then drops files without the
    Airflow/DAG markers (`python_importer.py:143-171`, `dag_file.py:75-101`).
    """
    from airflow.configuration import conf
    from airflow.sdk.importers.base import find_file_dag_definitions
    from airflow.sdk.importers.python_importer import might_contain_dag

    return [
        str(definition.path.relative_to(root))
        for definition in find_file_dag_definitions(Path(root), [".py", ".pyc"])
        if might_contain_dag(definition, safe_mode=True, conf=conf)
    ]


def write_json(path: str, payload: dict) -> None:
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle)
        handle.write("\n")


def fork_next_runs(manifest: str, out_dir: str) -> int:
    """One child per plugin-timetable DAG document: the built-ins are computed in Rust."""
    import airflow  # noqa: F401

    with open(manifest, encoding="utf-8") as handle:
        entries = json.load(handle)
    os.makedirs(out_dir, exist_ok=True)
    for index, entry in enumerate(entries):
        pid = os.fork()
        if pid == 0:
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
        os.waitpid(pid, 0)
    return 0


def fork_batch(manifest: str, out_dir: str) -> int:
    """`parsing_processes` equivalent: one warmed interpreter, one `fork()` per file."""
    import airflow  # noqa: F401  (warm the imports the children inherit)
    import airflow.dag_processing.bundles.local  # noqa: F401
    import airflow.example_dags  # noqa: F401

    with open(manifest, encoding="utf-8") as handle:
        entries = json.load(handle)
    os.makedirs(out_dir, exist_ok=True)
    failures = 0
    for index, entry in enumerate(entries):
        pid = os.fork()
        if pid == 0:
            try:
                payload = parse(**entry)
            except BaseException:
                payload = {"fileloc": entry.get("file"), "error": traceback.format_exc()}
            write_json(os.path.join(out_dir, f"{index}.json"), payload)
            os._exit(0)
        _, status = os.waitpid(pid, 0)
        if status != 0:
            failures += 1
            print(f"child {index} ({entry.get('file')}) exited with {status}", file=sys.stderr)
    return failures


def fork_callbacks(manifest: str, out_dir: str) -> int:
    """Run the callback requests the manager claimed, one `DagFileProcessor`-shaped bag per file.

    The reference's own `_execute_callbacks` does the context reconstruction and per-request error
    handling (`dag_processing/processor.py:343-470`); this mode only rebuilds the bag and the
    request objects from the DB payload.
    """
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
    with open(manifest, encoding="utf-8") as handle:
        entries = json.load(handle)
    os.makedirs(out_dir, exist_ok=True)
    log = structlog.get_logger()
    for index, entry in enumerate(entries):
        try:
            bag = BundleDagBag(
                dag_folder=entry["file"],
                bundle_path=entry["bundle_path"],
                bundle_name=entry["bundle_name"],
                load_op_links=False,
            )
            requests = [
                classes[item["req_class"]].from_json(item["req_data"])
                for item in entry["requests"]
            ]
            _execute_callbacks(bag, requests, log)
            payload = {"file": entry["file"], "count": len(requests)}
        except BaseException:
            payload = {"file": entry.get("file"), "error": traceback.format_exc()}
        write_json(os.path.join(out_dir, f"{index}.json"), payload)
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
    args = parser.parse_args()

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
        return fork_batch(args.manifest, args.out_dir or "/tmp/dagproc-out")
    if not (args.file and args.bundle_path and args.bundle_name):
        parser.error("--file/--bundle-path/--bundle-name or --manifest/--out-dir are required")
    json.dump(parse(args.file, args.bundle_path, args.bundle_name), sys.stdout)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
