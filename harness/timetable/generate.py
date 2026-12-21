#!/usr/bin/env python
"""Generate ``reference.json`` for the ``airflow-timetable`` port.

Runs the pinned 3.4.1 reference (``reference/airflow``, installed in ``.venv``) over every
corpus timetable plus a handful of synthetic timetables that the corpus does not contain
(``Continuous``, ``CronDataInterval``, ``DeltaDataInterval``), and records the exact
microsecond instants the reference produces.

For each (case, now, catchup, earliest) the reference is asked for up to three chained
runs: the first with ``last_automated_data_interval=None``, then feeding the previous
run's data interval back. ``utcnow()`` is frozen to ``now`` because the reference reads
the clock inside ``_skip_to_latest`` / catchup=False alignment / ``@once`` / continuous.

Usage:
    AIRFLOW_HOME=$PWD/config AIRFLOW_CONFIG=$PWD/config/airflow.cfg \
        .venv/bin/python harness/timetable/generate.py

The script only computes; it never opens the metadata database.
"""

from __future__ import annotations

import contextlib
import datetime
import json
import os
import sys
from importlib import metadata
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
os.environ.setdefault("AIRFLOW_HOME", str(ROOT / "config"))
os.environ.setdefault("AIRFLOW_CONFIG", str(ROOT / "config" / "airflow.cfg"))

import pendulum  # noqa: E402
from airflow.serialization.decoders import decode_timetable  # noqa: E402
from airflow.serialization.encoders import encode_timetable  # noqa: E402
from airflow.timetables.base import TimeRestriction  # noqa: E402
from airflow.timetables.events import EventsTimetable  # noqa: E402
from airflow.timetables.interval import (  # noqa: E402
    CronDataIntervalTimetable,
    DeltaDataIntervalTimetable,
)
from airflow.timetables.simple import ContinuousTimetable, OnceTimetable  # noqa: E402
from airflow.timetables.trigger import (  # noqa: E402
    CronPartitionTimetable,
    CronTriggerTimetable,
    DeltaTriggerTimetable,
)

UTC = pendulum.timezone("UTC")
NOW_RUNS = [
    pendulum.datetime(2026, 1, 1, tz="UTC"),
    pendulum.datetime(2026, 6, 15, 12, 34, 56, tz="UTC"),
]
MANUAL_RUN_AFTERS = [
    pendulum.datetime(2026, 1, 1, tz="UTC"),
    pendulum.datetime(2026, 6, 15, 12, 34, 56, tz="UTC"),
    pendulum.datetime(2026, 3, 8, 7, 30, tz="UTC"),
    pendulum.datetime(2026, 11, 1, 6, 45, tz="UTC"),
    # Europe/Zurich DST edges: inside the spring gap and on the fall-back fold.
    pendulum.datetime(2026, 3, 29, 1, 30, tz="UTC"),
    pendulum.datetime(2026, 10, 25, 0, 30, tz="UTC"),
]
CHAIN = 3

SUPPORTED_TYPES = {
    "airflow.timetables.simple.NullTimetable",
    "airflow.timetables.simple.OnceTimetable",
    "airflow.timetables.simple.ContinuousTimetable",
    "airflow.timetables.simple.AssetTriggeredTimetable",
    "airflow.timetables.simple.PartitionedAssetTimetable",
    "airflow.timetables.simple.PartitionedAtRuntime",
    "airflow.timetables.trigger.CronTriggerTimetable",
    "airflow.timetables.trigger.CronPartitionTimetable",
    "airflow.timetables.trigger.DeltaTriggerTimetable",
    "airflow.timetables.trigger.MultipleCronTriggerTimetable",
    "airflow.timetables.interval.CronDataIntervalTimetable",
    "airflow.timetables.interval.DeltaDataIntervalTimetable",
    "airflow.timetables.events.EventsTimetable",
    "airflow.timetables.assets.AssetOrTimeSchedule",
    "airflow.timetables.assets.AssetAndTimeSchedule",
}


def to_us(value: datetime.datetime) -> int:
    value = value.astimezone(datetime.timezone.utc)
    # All recorded values are after 1970, so int() truncation is exact.
    return int(value.timestamp()) * 1_000_000 + value.microsecond


def from_epoch_us(value: int) -> pendulum.DateTime:
    seconds, micros = divmod(value, 1_000_000)
    return pendulum.from_timestamp(seconds, tz="UTC").replace(microsecond=micros)


@contextlib.contextmanager
def frozen_now(now: pendulum.DateTime):
    # Modules imported utcnow by name; simple.py reaches it through the timezone module.
    with (
        mock.patch("airflow.timetables.interval.utcnow", return_value=now),
        mock.patch("airflow.timetables.trigger.utcnow", return_value=now),
        mock.patch("airflow._shared.timezones.timezone.utcnow", return_value=now),
    ):
        yield


def record_run(info) -> dict:
    interval = info.data_interval
    return {
        "logical_date_us": to_us(info.logical_date),
        "start_us": to_us(interval.start),
        "end_us": to_us(interval.end),
        "run_after_us": to_us(info.run_after),
    }


def chain(timetable, *, now, catchup: bool, earliest, latest) -> list[dict]:
    runs: list[dict] = []
    last = None
    for _ in range(CHAIN):
        restriction = TimeRestriction(earliest=earliest, latest=latest, catchup=catchup)
        with frozen_now(now):
            info = timetable.next_dagrun_info(
                last_automated_data_interval=last, restriction=restriction
            )
        if info is None:
            break
        runs.append(record_run(info))
        last = info.data_interval
    return runs


def chain_v2(timetable, *, now, catchup: bool, earliest, latest) -> list[dict]:
    """`Dag.next_dagrun_info` path (`next_dagrun_info_v2`) recording partition fields too."""
    runs: list[dict] = []
    last = None
    for _ in range(CHAIN):
        restriction = TimeRestriction(earliest=earliest, latest=latest, catchup=catchup)
        with frozen_now(now):
            info = timetable.next_dagrun_info_v2(
                last_dagrun_info=last, restriction=restriction
            )
        if info is None:
            break
        interval = info.data_interval
        runs.append(
            {
                "logical_date_us": to_us(info.logical_date) if info.logical_date else None,
                "start_us": to_us(interval.start) if interval else None,
                "end_us": to_us(interval.end) if interval else None,
                "run_after_us": to_us(info.run_after) if info.run_after else None,
                "partition_key": info.partition_key,
                "partition_date_us": to_us(info.partition_date) if info.partition_date else None,
            }
        )
        last = info
    return runs


def record_manual(timetable) -> list[dict]:
    records = []
    for run_after in MANUAL_RUN_AFTERS:
        interval = timetable.infer_manual_data_interval(run_after=run_after)
        records.append(
            {
                "run_after_us": to_us(run_after),
                "start_us": to_us(interval.start),
                "end_us": to_us(interval.end),
            }
        )
    return records


def restriction_bounds(case: dict) -> tuple[pendulum.DateTime | None, pendulum.DateTime | None]:
    start = case.get("start_date")
    end = case.get("end_date")
    earliest = pendulum.from_timestamp(float(start), tz="UTC") if start is not None else None
    latest = pendulum.from_timestamp(float(end), tz="UTC") if end is not None else None
    return earliest, latest


def build_case(case: dict, source: str) -> dict:
    declared_type = case["timetable"]["__type"]
    entry = {
        "dag_id": case["dag_id"],
        "source": source,
        "type": declared_type,
        "serialized": {
            key: case[key]
            for key in ("timetable", "timezone", "start_date", "end_date", "catchup", "schedule")
        },
        "supported": declared_type in SUPPORTED_TYPES,
        "decode_error": None,
        "chains": [],
        "manual": [],
    }
    if not entry["supported"]:
        return entry

    try:
        timetable = decode_timetable(case["timetable"])
    except Exception as exc:  # noqa: BLE001 - the reference is the oracle, record what it says
        entry["decode_error"] = f"{type(exc).__name__}: {exc}"
        return entry

    earliest, latest = restriction_bounds(case)
    # The matrix asks for start_date and start_date + 1 day. With no start date both are
    # None, so one chain is enough.
    if earliest is None:
        earliest_variants: list[pendulum.DateTime | None] = [None]
    else:
        earliest_variants = [earliest, earliest + datetime.timedelta(days=1)]

    for now in NOW_RUNS:
        for catchup in (True, False):
            for candidate in earliest_variants:
                entry["chains"].append(
                    {
                        "now_us": to_us(now),
                        "catchup": catchup,
                        "earliest_us": None if candidate is None else to_us(candidate),
                        "latest_us": None if latest is None else to_us(latest),
                        "runs": chain(
                            timetable,
                            now=now,
                            catchup=catchup,
                            earliest=candidate,
                            latest=latest,
                        ),
                    }
                )
    entry["manual"] = record_manual(timetable)
    if declared_type == "airflow.timetables.trigger.CronPartitionTimetable":
        entry["v2_chains"] = []
        for now in NOW_RUNS:
            for catchup in (True, False):
                for candidate in earliest_variants:
                    entry["v2_chains"].append(
                        {
                            "now_us": to_us(now),
                            "catchup": catchup,
                            "earliest_us": None if candidate is None else to_us(candidate),
                            "latest_us": None if latest is None else to_us(latest),
                            "runs": chain_v2(
                                timetable,
                                now=now,
                                catchup=catchup,
                                earliest=candidate,
                                latest=latest,
                            ),
                        }
                    )
    return entry


def synthetic_cases() -> list[dict]:
    """Serialized timetables the corpus does not exercise, built with the reference encoder."""

    def case(dag_id: str, timetable, *, timezone_name: str, start, end=None, catchup=False):
        return {
            "dag_id": dag_id,
            "timetable": encode_timetable(timetable),
            "timezone": timezone_name,
            "start_date": start,
            "end_date": end,
            "catchup": catchup,
            "schedule": None,
        }

    cases = [
        case(
            "synth_cron_data_daily_utc",
            CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
            timezone_name="UTC",
            start="1609459200.0",
        ),
        case(
            "synth_cron_data_catchup_daily_utc",
            CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
            timezone_name="UTC",
            start="1609459200.0",
            catchup=True,
        ),
        case(
            "synth_cron_data_hourly_zurich",
            CronDataIntervalTimetable("@hourly", timezone="Europe/Zurich"),
            timezone_name="Europe/Zurich",
            start="1774656000.0",  # 2026-03-28T00:00:00Z
            catchup=True,
        ),
        case(
            "synth_cron_data_spring_gap_zurich",
            CronDataIntervalTimetable("30 2 * * *", timezone="Europe/Zurich"),
            timezone_name="Europe/Zurich",
            start="1774656000.0",
            catchup=True,
        ),
        case(
            "synth_cron_data_fall_fold_zurich",
            CronDataIntervalTimetable("30 2 * * *", timezone="Europe/Zurich"),
            timezone_name="Europe/Zurich",
            start="1792800000.0",  # 2026-10-24T00:00:00Z
            catchup=True,
        ),
        case(
            "synth_cron_data_preset_daily",
            CronDataIntervalTimetable("@daily", timezone="UTC"),
            timezone_name="UTC",
            start="1609459200.0",
        ),
        case(
            "synth_cron_data_no_start",
            CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
            timezone_name="UTC",
            start=None,
        ),
        case(
            "synth_delta_data_hourly",
            DeltaDataIntervalTimetable(datetime.timedelta(hours=1)),
            timezone_name="UTC",
            start="1609459200.0",
        ),
        case(
            "synth_delta_data_no_start",
            DeltaDataIntervalTimetable(datetime.timedelta(days=1)),
            timezone_name="UTC",
            start=None,
        ),
        case(
            "synth_cron_trigger_spring_gap_zurich",
            CronTriggerTimetable("30 2 * * *", timezone="Europe/Zurich"),
            timezone_name="Europe/Zurich",
            start="1774656000.0",
        ),
        case(
            "synth_cron_trigger_hourly_dst_zurich",
            CronTriggerTimetable("*/15 * * * *", timezone="Europe/Zurich"),
            timezone_name="Europe/Zurich",
            start="1774744200.0",  # 2026-03-29T00:30:00Z, just before the spring gap
        ),
        case(
            "synth_cron_trigger_fall_fold_hourly_zurich",
            CronTriggerTimetable("30 * * * *", timezone="Europe/Zurich"),
            timezone_name="Europe/Zurich",
            start="1792800000.0",
            catchup=True,
        ),
        case(
            "synth_cron_trigger_preset_daily",
            CronTriggerTimetable("@daily", timezone="UTC"),
            timezone_name="UTC",
            start="1609459200.0",
        ),
        case(
            "synth_cron_trigger_preset_hourly_no_start",
            CronTriggerTimetable("@hourly", timezone="Europe/Zurich"),
            timezone_name="Europe/Zurich",
            start=None,
        ),
        case(
            "synth_cron_trigger_monday",
            CronTriggerTimetable("0 0 * * 1", timezone="UTC"),
            timezone_name="UTC",
            start="1767225600.0",  # 2026-01-01T00:00:00Z
            catchup=True,
        ),
        case(
            "synth_cron_trigger_lists",
            CronTriggerTimetable("0 0 * * 1,3,5", timezone="UTC"),
            timezone_name="UTC",
            start="1767225600.0",
            catchup=True,
        ),
        case(
            "synth_cron_trigger_names",
            CronTriggerTimetable("0 0 * * mon-fri", timezone="UTC"),
            timezone_name="UTC",
            start="1767225600.0",
            catchup=True,
        ),
        case(
            "synth_cron_trigger_month_step",
            CronTriggerTimetable("0 0 */3 * *", timezone="UTC"),
            timezone_name="UTC",
            start="1767225600.0",
            catchup=True,
        ),
        case(
            "synth_cron_trigger_minute_start_step",
            CronTriggerTimetable("5/15 * * * *", timezone="UTC"),
            timezone_name="UTC",
            start="1767225600.0",
            catchup=True,
        ),
        case(
            "synth_cron_trigger_range_step",
            CronTriggerTimetable("0 0 * * 0-6/2", timezone="UTC"),
            timezone_name="UTC",
            start="1767225600.0",
            catchup=True,
        ),
        case(
            "synth_cron_trigger_wrap_range",
            CronTriggerTimetable("0 0 * * 5-1", timezone="UTC"),
            timezone_name="UTC",
            start="1767225600.0",
            catchup=True,
        ),
        case(
            "synth_cron_trigger_leap_day",
            CronTriggerTimetable("0 0 29 2 *", timezone="UTC"),
            timezone_name="UTC",
            start="1767225600.0",
            catchup=True,
        ),
        case(
            "synth_cron_trigger_month_end",
            CronTriggerTimetable("0 0 31 * *", timezone="UTC"),
            timezone_name="UTC",
            start="1767225600.0",
            catchup=True,
        ),
        case(
            "synth_cron_trigger_last_day",
            CronTriggerTimetable("0 0 L * *", timezone="UTC"),
            timezone_name="UTC",
            start="1767225600.0",
            catchup=True,
        ),
        case(
            "synth_cron_trigger_nearest_weekday",
            CronTriggerTimetable("0 0 15W * *", timezone="UTC"),
            timezone_name="UTC",
            start="1767225600.0",
            catchup=True,
        ),
        case(
            "synth_cron_trigger_nth_weekday",
            CronTriggerTimetable("0 0 * * 1#2", timezone="UTC"),
            timezone_name="UTC",
            start="1767225600.0",
            catchup=True,
        ),
        case(
            "synth_cron_trigger_last_friday",
            CronTriggerTimetable("0 0 * * L5", timezone="UTC"),
            timezone_name="UTC",
            start="1767225600.0",
            catchup=True,
        ),
        case(
            "synth_cron_trigger_dom_or_dow",
            CronTriggerTimetable("0 0 1 * 1", timezone="UTC"),
            timezone_name="UTC",
            start="1767225600.0",
            catchup=True,
        ),
        case(
            "synth_cron_trigger_interval_and_run_immediately_delta",
            CronTriggerTimetable(
                "*/10 * * * *",
                timezone="UTC",
                interval=datetime.timedelta(minutes=5),
                run_immediately=datetime.timedelta(minutes=10),
            ),
            timezone_name="UTC",
            start="1609459200.0",
        ),
        case(
            "synth_cron_trigger_run_immediately",
            CronTriggerTimetable("0 0 * * *", timezone="UTC", run_immediately=True),
            timezone_name="UTC",
            start="1609459200.0",
        ),
        case(
            "synth_delta_trigger_interval",
            DeltaTriggerTimetable(
                datetime.timedelta(minutes=15), interval=datetime.timedelta(minutes=5)
            ),
            timezone_name="UTC",
            start="1609459200.0",
        ),
        case(
            "synth_once_no_start",
            OnceTimetable(),
            timezone_name="UTC",
            start=None,
        ),
        case(
            "synth_once_end_before_start",
            OnceTimetable(),
            timezone_name="UTC",
            start="1767225600.0",
            end="1767139200.0",  # 2025-12-31T00:00:00Z
        ),
        case(
            "synth_cron_trigger_end_date",
            CronTriggerTimetable("0 0 * * *", timezone="UTC"),
            timezone_name="UTC",
            start="1767225600.0",
            end="1767312000.0",  # 2026-01-02T00:00:00Z
            catchup=True,
        ),
        case(
            "synth_cron_data_end_date",
            CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
            timezone_name="UTC",
            start="1767225600.0",
            end="1767312000.0",
            catchup=True,
        ),
        case(
            "synth_delta_trigger_end_date",
            DeltaTriggerTimetable(datetime.timedelta(hours=12)),
            timezone_name="UTC",
            start="1767225600.0",
            end="1767268800.0",  # 2026-01-01T12:00:00Z
            catchup=True,
        ),
        case(
            "synth_continuous",
            ContinuousTimetable(),
            timezone_name="UTC",
            start="1609459200.0",
        ),
        case(
            "synth_continuous_future_start",
            ContinuousTimetable(),
            timezone_name="UTC",
            start="1798761600.0",  # 2027-01-01T00:00:00Z
        ),
        case(
            "synth_continuous_no_start",
            ContinuousTimetable(),
            timezone_name="UTC",
            start=None,
        ),
        case(
            "synth_cron_partition_daily_utc",
            CronPartitionTimetable("0 0 * * *", timezone="UTC"),
            timezone_name="UTC",
            start="1609459200.0",
        ),
        case(
            "synth_cron_partition_offset_day",
            CronPartitionTimetable(
                "0 0 * * *", timezone="UTC", run_offset=1, key_format="%Y-%m-%d"
            ),
            timezone_name="UTC",
            start="1767225600.0",
            catchup=True,
        ),
        case(
            "synth_cron_partition_hourly_fall_fold_zurich",
            CronPartitionTimetable("30 * * * *", timezone="Europe/Zurich"),
            timezone_name="Europe/Zurich",
            start="1792800000.0",
            catchup=True,
        ),
        case(
            "synth_cron_partition_spring_gap_zurich_offset",
            CronPartitionTimetable(
                "30 2 * * *", timezone="Europe/Zurich", run_offset=-1, key_format="%Y-%m-%d"
            ),
            timezone_name="Europe/Zurich",
            start="1774656000.0",
            end="1775000000.0",
            catchup=True,
        ),
        case(
            "synth_cron_partition_end_date",
            CronPartitionTimetable("0 0 * * *", timezone="America/New_York", run_offset=-1),
            timezone_name="America/New_York",
            start="1767225600.0",
            end="1767312000.0",
            catchup=False,
        ),
        case(
            "synth_events",
            EventsTimetable(
                event_dates=[
                    pendulum.datetime(2026, 3, 8, 9, 30, tz="UTC"),
                    pendulum.datetime(2026, 3, 29, 1, 30, tz="UTC"),
                    pendulum.datetime(2026, 11, 1, 6, 45, tz="UTC"),
                ],
                restrict_to_events=True,
            ),
            timezone_name="UTC",
            start="1774656000.0",
            catchup=False,
        ),
    ]
    return cases


def main() -> int:
    cases_path = ROOT / "harness" / "timetable" / "cases.json"
    out_path = ROOT / "harness" / "timetable" / "reference.json"
    corpus = json.loads(cases_path.read_text())
    synthetic = synthetic_cases()

    entries = [build_case(case, "corpus") for case in corpus]
    entries.extend(build_case(case, "synthetic") for case in synthetic)

    failed = [e for e in entries if e["supported"] and e["decode_error"]]
    if failed:
        for entry in failed:
            print(f"decode failed: {entry['dag_id']}: {entry['decode_error']}", file=sys.stderr)
        return 1

    payload = {
        "generator": "harness/timetable/generate.py",
        "airflow_version": metadata.version("apache-airflow"),
        "note": (
            "All instants are integer microseconds since the Unix epoch, UTC. A chain starts "
            "with last=None and feeds each run's data interval into the next call, up to 3 runs. "
            "earliest is start_date or start_date + 1 day (one None chain when there is no "
            "start_date); latest is end_date. utcnow() is frozen to now_us."
        ),
        "now_us": [to_us(now) for now in NOW_RUNS],
        "manual_run_after_us": [to_us(value) for value in MANUAL_RUN_AFTERS],
        "chain": CHAIN,
        "cases": entries,
    }
    out_path.write_text(json.dumps(payload, indent=1) + "\n")

    supported = [e for e in entries if e["supported"]]
    unsupported = [e for e in entries if not e["supported"]]
    runs = sum(len(c["runs"]) for e in supported for c in e["chains"])
    print(
        f"wrote {out_path}: {len(entries)} cases "
        f"({len(supported)} supported / {len(unsupported)} unsupported), "
        f"{sum(len(e['chains']) for e in supported)} chains, {runs} runs"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
