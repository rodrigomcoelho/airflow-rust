#!/usr/bin/env python3
"""Timetable child (F10c): user/plugin timetable methods only.

The Rust backfill engine decodes and schedules every built-in timetable natively. Only a
custom/plugin timetable needs Python: this short-lived child decodes the serialized timetable
(importing the user's timetable module only when the class needs it), asks it for `periodic`,
`partitioned` and its `DagRunInfo` slots for the window, and, for a partitioned create, asks the
timetable for each run id (`generate_run_id`). A manual run with a logical date asks only for
`infer_manual_data_interval`. Validation, row writes, dry-run filtering and error framing all
stay in Rust.
"""

from __future__ import annotations

import json
import sys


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


def main() -> str:
    request = json.load(sys.stdin)
    modes = {"backfill_plan": plan, "manual_interval": manual_interval}
    if request.get("mode") not in modes:
        raise ValueError(f"unknown backfill timetable child mode: {request.get('mode')!r}")
    answer = modes[request["mode"]](request)
    return json.dumps(answer, separators=(",", ":"), ensure_ascii=False)


if __name__ == "__main__":
    try:
        print(main())
    except Exception as error:  # noqa: BLE001 - one JSON line for the Rust caller
        print(json.dumps({"status": 500, "detail": f"{type(error).__name__}: {error}"}))
