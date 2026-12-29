#!/usr/bin/env python3
"""Timetable child (F10c): user/plugin timetable methods only.

The Rust backfill engine decodes and schedules every built-in timetable natively. Only a
custom/plugin timetable needs Python: this short-lived child decodes the serialized timetable
(importing the user's timetable module only when the class needs it), asks it for `periodic`,
`partitioned` and its `DagRunInfo` slots for the window, and, for a partitioned create, asks the
timetable for each run id (`generate_run_id`). A manual run with a logical date asks only for
`infer_manual_data_interval`. With `--serve` the child stays up for the scheduler, one JSON
request per line, and answers `scheduled_run`: the run of a pending slot and the slot after it.
Validation, row writes, dry-run filtering and error framing all
stay in Rust.
"""

from __future__ import annotations

import json
import logging
import os
import sys
from types import SimpleNamespace


def isoformat(value):
    return value.isoformat() if value is not None else None


def run_id(timetable, info) -> str:
    from airflow.utils.types import DagRunType

    return timetable.generate_run_id(
        run_type=DagRunType.BACKFILL_JOB,
        data_interval=info.data_interval,
        partition_key=info.partition_key,
        run_after=info.run_after,
    )


def plan(request: dict) -> dict:
    from airflow.serialization.decoders import decode_timetable
    from airflow.timetables.base import TimeRestriction
    import pendulum

    timetable = decode_timetable(request["timetable"])
    periodic = bool(timetable.periodic)
    partitioned = bool(getattr(timetable, "partitioned", False))
    result = {"periodic": periodic, "partitioned": partitioned, "infos": [], "run_ids": []}
    if not periodic:
        return result
    earliest = pendulum.parse(request["from_date"])
    latest = pendulum.parse(request["to_date"])
    infos = []
    if partitioned:
        infos = list(timetable.iter_partition_dagrun_infos(earliest=earliest, latest=latest))
    else:
        restriction = TimeRestriction(earliest=earliest, latest=latest, catchup=True)
        info = None
        try:
            while True:
                info = timetable.next_dagrun_info_v2(
                    last_dagrun_info=info, restriction=restriction
                )
                if not info:
                    break
                infos.append(info)
        except Exception:
            # Mirrors `Dag.iter_dagrun_infos_between`: a timetable error ends the iteration and
            # keeps the runs already produced.
            pass
    result["infos"] = [
        {
            "logical_date": isoformat(info.logical_date),
            "data_interval_start": isoformat(info.data_interval.start)
            if info.data_interval is not None
            else None,
            "data_interval_end": isoformat(info.data_interval.end)
            if info.data_interval is not None
            else None,
            "run_after": isoformat(info.run_after),
            "partition_key": info.partition_key,
            "partition_date": isoformat(info.partition_date),
        }
        for info in infos
    ]
    if partitioned and request.get("generate_run_ids"):
        result["run_ids"] = [run_id(timetable, info) for info in infos]
    return result


def manual_interval(request: dict) -> dict:
    from airflow.serialization.decoders import decode_timetable
    import pendulum

    timetable = decode_timetable(request["timetable"])
    run_after = pendulum.parse(request["run_after"]).in_timezone("UTC")
    interval = timetable.infer_manual_data_interval(run_after=run_after)
    return {
        "data_interval_start": isoformat(interval.start),
        "data_interval_end": isoformat(interval.end),
    }


def run_info(info) -> dict:
    interval = info.data_interval
    return {
        "logical_date": isoformat(info.logical_date),
        "data_interval_start": isoformat(interval.start) if interval else None,
        "data_interval_end": isoformat(interval.end) if interval else None,
        "run_after": isoformat(info.run_after),
        "partition_key": info.partition_key,
        "partition_date": isoformat(info.partition_date),
    }


def scheduled_run(request: dict) -> dict:
    """`SchedulerJobRunner._create_dag_runs` and then `DagModel.calculate_dagrun_date_fields`."""
    from airflow.configuration import conf
    from airflow.models.dagrun import RUN_ID_REGEX
    from airflow.serialization.decoders import decode_timetable
    from airflow.timetables.base import DataInterval, TimeRestriction
    from airflow.utils.types import DagRunType
    import pendulum
    import re

    def date(value):
        return pendulum.parse(value) if value else None

    timetable = decode_timetable(request["timetable"])
    slot = request["slot"]
    start, end = date(slot["data_interval_start"]), date(slot["data_interval_end"])
    info = timetable.next_run_info_from_dag_model(
        dag_model=SimpleNamespace(
            next_dagrun=date(slot["next_dagrun"]),
            next_dagrun_data_interval=DataInterval(start, end) if start and end else None,
            next_dagrun_create_after=date(slot["create_after"]),
            next_dagrun_partition_key=slot["partition_key"],
            next_dagrun_partition_date=date(slot["partition_date"]),
        )
    )
    interval = info.data_interval
    # A run already holds the slot: the next one follows that run, and no id is generated.
    existing = date(request["existing_run_after"])
    run_id = None
    if existing is None:
        run_id = timetable.generate_run_id(
            run_type=DagRunType.SCHEDULED,
            run_after=info.run_after,
            data_interval=interval,
            partition_key=info.partition_key,
        )
        # `SerializedDAG.create_dagrun` refuses these.
        if ".." in run_id and not conf.getboolean("core", "allow_double_dot_in_ids", fallback=False):
            raise ValueError(f"The run_id '{run_id}' must not contain '..' to prevent path traversal")
        if not re.match(RUN_ID_REGEX, run_id):
            regex = conf.get("scheduler", "allowed_run_id_pattern").strip()
            if not regex or not re.match(regex, run_id):
                raise ValueError(
                    f"The run_id provided '{run_id}' does not match regex pattern '{regex}' or '{RUN_ID_REGEX}'"
                )
    created = SimpleNamespace(
        run_after=existing or info.run_after,
        logical_date=info.logical_date,
        data_interval_start=interval.start if interval else None,
        data_interval_end=interval.end if interval else None,
        partition_key=info.partition_key,
        partition_date=info.partition_date,
    )
    last = timetable.run_info_from_dag_run(dag_run=created)
    restriction = request["restriction"]
    try:
        following = timetable.next_dagrun_info_v2(
            last_dagrun_info=last,
            restriction=TimeRestriction(
                earliest=date(restriction["earliest"]),
                latest=date(restriction["latest"]),
                catchup=restriction["catchup"],
            ),
        )
    except Exception:
        # `SerializedDAG.next_dagrun_info` logs and returns None on timetable errors.
        logging.getLogger("airflow.timetable_child").exception("Failed to fetch run info")
        following = None
    return {
        "run_id": run_id,
        "run": run_info(info),
        "next": run_info(following) if following else None,
    }


def answer(request: dict) -> str:
    modes = {"backfill_plan": plan, "manual_interval": manual_interval, "scheduled_run": scheduled_run}
    if request.get("mode") not in modes:
        raise ValueError(f"unknown backfill timetable child mode: {request.get('mode')!r}")
    result = modes[request["mode"]](request)
    return json.dumps(result, separators=(",", ":"), ensure_ascii=False)


def failure(error: Exception) -> str:
    return json.dumps({"status": 500, "detail": f"{type(error).__name__}: {error}"})


def serve() -> None:
    protocol = os.fdopen(os.dup(1), "w")
    os.dup2(2, 1)  # whatever a timetable prints goes to the scheduler log, not into the protocol
    for line in sys.stdin:
        try:
            response = answer(json.loads(line))
        except Exception as error:  # noqa: BLE001 - one JSON line for the Rust caller
            response = failure(error)
        protocol.write(response + "\n")
        protocol.flush()


if __name__ == "__main__":
    if "--serve" in sys.argv:
        serve()
    else:
        try:
            print(answer(json.load(sys.stdin)))
        except Exception as error:  # noqa: BLE001 - one JSON line for the Rust caller
            print(failure(error))
