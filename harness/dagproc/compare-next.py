"""Compare the parse child's `next_dagrun*` with the columns the reference dag-processor wrote."""

from __future__ import annotations

import datetime as dt
import json
import pathlib
import sys

DRIFT_MINUTES = {"*/1 * * * *"}


def parse_time(value: str | None) -> dt.datetime | None:
    if not value:
        return None
    return dt.datetime.fromisoformat(value)


def drifts(row: dict) -> bool:
    """True when the slot is a function of `now`, which moved between the two captures:
    delta timetables (`now + delta`) and `*/1` crons (the next minute)."""
    summary = row.get("timetable_summary") or ""
    return (
        row["timetable_type"].endswith("DeltaTriggerTimetable")
        or row["timetable_type"].endswith("CronPartitionTimetable")
        or summary in DRIFT_MINUTES
    )


def main() -> int:
    reference_path, out_dir = sys.argv[1], pathlib.Path(sys.argv[2])
    reference = {row["dag_id"]: row for row in json.loads(pathlib.Path(reference_path).read_text())}
    got: dict[str, dict | None] = {}
    errors: list[str] = []
    for path in sorted(out_dir.glob("*.json")):
        payload = json.loads(path.read_text())
        if "error" in payload:
            errors.append(f"{payload.get('dag_id')}: {payload['error'].splitlines()[-1]}")
            continue
        got[payload["dag_id"]] = payload["next"]

    exact = drifted = empty = failed = 0
    for dag_id, row in reference.items():
        # Partitioned timetables have no logical date, only `create_after` and the partition key.
        children = row["next_dagrun"] is not None or row["next_dagrun_create_after"] is not None
        if dag_id not in got:
            failed += 1
            print(f"MISSING {dag_id}")
            continue
        mine = got[dag_id]
        if not children:
            if mine is not None:
                failed += 1
                print(f"EXPECTED NULL {dag_id}: {mine}")
            else:
                empty += 1
            continue
        if mine is None:
            failed += 1
            print(f"EXPECTED A RUN {dag_id}")
            continue
        if not drifts(row):
            fields = [
                "next_dagrun",
                "next_dagrun_data_interval_start",
                "next_dagrun_data_interval_end",
                "next_dagrun_create_after",
                "next_dagrun_partition_key",
                "next_dagrun_partition_date",
            ]
            differences = [
                f"{field}: {row[field]} != {mine[field]}"
                for field in fields
                if parse_time(row[field]) != parse_time(mine[field])
            ]
            if differences:
                failed += 1
                print(f"MISMATCH {dag_id}: {differences[:3]}")
            else:
                exact += 1
            continue
        start = parse_time(row["next_dagrun_data_interval_start"])
        end = parse_time(row["next_dagrun_data_interval_end"])
        mine_start = parse_time(mine["next_dagrun_data_interval_start"])
        mine_end = parse_time(mine["next_dagrun_data_interval_end"])
        if (start is None) != (mine_start is None) or (start and end and mine_start and mine_end and end - start != mine_end - mine_start):
            failed += 1
            print(f"MISMATCH {dag_id}: interval {start}..{end} != {mine_start}..{mine_end}")
        else:
            drifted += 1

    for line in errors[:5]:
        print(f"ERROR {line}")
    print(f"next-run: {exact} exact, {drifted} drift-prone within one period, {empty} correctly null, "
          f"{failed} failed, {len(errors)} errors")
    return 0 if not (failed or errors) else 1


if __name__ == "__main__":
    sys.exit(main())
