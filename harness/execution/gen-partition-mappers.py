"""Generate partition-mapper fixtures from the installed 3.4.1 classes.

Run inside the apache/airflow:3.4.1 image:
    python /tmp/gen_mappers.py > partition-mappers.json
"""
import json
import traceback
from datetime import datetime, timezone

from airflow.partition_mappers import (
    AllowedKeyMapper,
    ChainMapper,
    FanOutMapper,
    FixedKeyMapper,
    HourWindow,
    IdentityMapper,
    MinimumCount,
    ProductMapper,
    RollupMapper,
    SegmentWindow,
    StartOfDayMapper,
    StartOfHourMapper,
    StartOfMonthMapper,
    StartOfQuarterMapper,
    StartOfWeekMapper,
    StartOfYearMapper,
    WaitForAll,
    WeekWindow,
    Window,
    DayWindow,
    MonthWindow,
    QuarterWindow,
    YearWindow,
)
from airflow.serialization.encoders import (
    encode_partition_mapper,
    encode_wait_policy,
    encode_window,
)


def serialized(mapper):
    return encode_partition_mapper(mapper)


def temporal(cls, **kwargs):
    return cls(**kwargs)


def record(cases, mapper, key, downstream_key=None, expect="ok"):
    case = {"mapper": serialized(mapper), "key": key, "expect": expect}
    try:
        downstream = mapper.to_downstream(key)
        if isinstance(downstream, str):
            downstream = [downstream]
        case["downstream"] = list(downstream)
    except Exception as error:  # noqa: BLE001 - the exact message is the fixture
        case["downstream_error"] = str(error)
    if downstream_key is None:
        downstream_key = case.get("downstream", [""])[0] if case.get("downstream") else ""
    case["downstream_key"] = downstream_key
    if mapper.is_rollup or type(mapper).__name__ == "FanOutMapper":
        case["window"] = encode_window(mapper.window)
    if mapper.is_rollup:
        try:
            case["window"] = encode_window(mapper.window)
            case["wait_policy"] = encode_wait_policy(mapper.wait_policy)
            case["upstream"] = sorted(mapper.to_upstream(downstream_key))
        except Exception as error:  # noqa: BLE001
            case["upstream_error"] = str(error)
    try:
        anchor = mapper.to_partition_date(downstream_key)
        case["partition_date"] = None if anchor is None else anchor.isoformat()
    except Exception as error:  # noqa: BLE001
        case["partition_date_error"] = str(error)
    cases.append(case)


def main():
    cases = []
    utc_keys = ["2024-03-13T10:42:15", "2024-01-01T00:00:00", "2024-12-31T23:59:59"]
    for factory in (
        StartOfHourMapper,
        StartOfDayMapper,
        StartOfWeekMapper,
        StartOfMonthMapper,
        StartOfQuarterMapper,
        StartOfYearMapper,
    ):
        for key in utc_keys:
            record(cases, temporal(factory, timezone="UTC"), key)
        # DST days in a real timezone: the gap and the fold.
        for key in ("2024-03-10T02:30:00", "2024-11-03T01:30:00"):
            record(cases, temporal(factory, timezone="America/New_York"), key)
    # Week start across year boundaries (ISO week 1 and 53).
    for key in ("2021-01-01T00:00:00", "2026-01-01T12:00:00", "2024-12-30T00:00:00"):
        record(cases, temporal(StartOfWeekMapper, timezone="UTC"), key)

    # Fixed-offset timezones serialize as their offset in seconds.
    import pendulum

    for offset in (19800, -18000, 0):
        record(cases, StartOfDayMapper(timezone=pendulum.FixedTimezone(offset)), "2024-03-13T10:42:15")
        record(cases, StartOfHourMapper(timezone=pendulum.FixedTimezone(offset)), "2024-03-13T10:42:15")

    # Bad keys.
    record(cases, temporal(StartOfDayMapper, timezone="UTC"), "not-a-date")
    record(
        cases,
        temporal(StartOfDayMapper, timezone="UTC", input_format="%Y-%m-%d", output_format="%Y-%m-%d"),
        "2024-13-40",
    )

    # AllowedKey: valid and unknown.
    allowed = AllowedKeyMapper(allowed_keys=["a", "b"])
    record(cases, allowed, "a")
    record(cases, allowed, "c")

    # Product and chain.
    record(cases, ProductMapper(StartOfMonthMapper(), FixedKeyMapper(downstream_key="all")), "2024-03-13T10:42:15|anything")
    record(cases, ChainMapper(StartOfDayMapper(), StartOfMonthMapper()), "2024-03-13T10:42:15")

    # Fan-out: weekly upstream to daily keys, forward and backward.
    record(cases, FanOutMapper(upstream_mapper=StartOfWeekMapper(), window=WeekWindow()), "2024-03-13T10:42:15")
    backward = WeekWindow(direction=Window.Direction.BACKWARD)
    record(cases, FanOutMapper(upstream_mapper=StartOfWeekMapper(), window=backward), "2024-03-13T10:42:15")

    # Rollup: a week of days into one week, a month of days, a year of months.
    record(cases, RollupMapper(upstream_mapper=StartOfDayMapper(), window=WeekWindow()), "", downstream_key="2024-03-11")
    record(cases, RollupMapper(upstream_mapper=StartOfDayMapper(), window=MonthWindow()), "", downstream_key="2024-02-01")
    record(cases, RollupMapper(upstream_mapper=StartOfMonthMapper(), window=YearWindow()), "", downstream_key="2024-01-01")
    record(
        cases,
        RollupMapper(upstream_mapper=StartOfDayMapper(), window=WeekWindow(), wait_policy=MinimumCount(3)),
        "",
        downstream_key="2024-03-11",
    )
    record(
        cases,
        RollupMapper(upstream_mapper=StartOfDayMapper(), window=QuarterWindow()),
        "",
        downstream_key="2024-04-01",
    )

    # Segment window with a fixed key.
    record(
        cases,
        RollupMapper(upstream_mapper=FixedKeyMapper(downstream_key="all"), window=SegmentWindow(segments=["x", "y", "z"])),
        "",
        downstream_key="all",
    )

    # DST days through a rollup window: the expected keys must be the real wall hours.
    for zone, day in (
        ("America/New_York", "2024-03-10"),
        ("America/New_York", "2024-11-03"),
        ("Australia/Lord_Howe", "2024-10-06"),
    ):
        record(
            cases,
            RollupMapper(upstream_mapper=StartOfDayMapper(timezone=zone), window=DayWindow()),
            "",
            downstream_key=day,
        )

    # A categorical fan-out keeps non-date keys.
    record(
        cases,
        FanOutMapper(
            upstream_mapper=IdentityMapper(),
            window=SegmentWindow(segments=["us", "eu"]),
            downstream_mapper=IdentityMapper(),
        ),
        "anything",
    )

    # Keys that used to panic while decoding.
    for key in ("2024-13", "2024-02-30", "2024-01-01T25", "2024-0٣-01"):
        record(cases, StartOfMonthMapper(), "", downstream_key=key, expect="error")
        record(cases, StartOfHourMapper(), "", downstream_key=key, expect="error")

    # Wait policies on their own.
    policies = []
    for policy in (WaitForAll(), MinimumCount(5), MinimumCount(-3), MinimumCount(9)):
        for matched, expected in ((0, 0), (3, 7), (5, 7), (7, 7)):
            satisfaction = policy.is_satisfied_by_keys(
                matched={f"k{i}" for i in range(matched)}, expected={f"k{i}" for i in range(expected)}
            )
            policies.append(
                {
                    "policy": encode_wait_policy(policy),
                    "matched": matched,
                    "expected": expected,
                    "satisfied": satisfaction.satisfied,
                    "unreachable": satisfaction.unreachable,
                    "unreachable_reason": satisfaction.unreachable_reason,
                }
            )

    print(json.dumps({"cases": cases, "wait_policies": policies}, indent=2, default=str))


main()
