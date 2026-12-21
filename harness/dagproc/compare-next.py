"""Compare the native/plugin `next_dagrun*` rows with the columns the reference dag-processor wrote."""

from __future__ import annotations

import datetime as dt
import json
import pathlib
import sys

DRIFT_MINUTES = {"*/1 * * * *"}
FIELDS = (
    "next_dagrun",
    "next_dagrun_data_interval_start",
    "next_dagrun_data_interval_end",
    "next_dagrun_create_after",
    "next_dagrun_partition_key",
    "next_dagrun_partition_date",
)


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


def load_candidate(target: pathlib.Path) -> tuple[dict[str, dict | None], list[str]]:
    got: dict[str, dict | None] = {}
    errors: list[str] = []
    if target.is_dir():
        for path in sorted(target.glob("*.json")):
            payload = json.loads(path.read_text())
            if "error" in payload:
                errors.append(f"{payload.get('dag_id')}: {payload['error'].splitlines()[-1]}")
                continue
            got[payload["dag_id"]] = payload["next"]
        return got, errors
    rows = json.loads(target.read_text())
    for row in rows:
        if "error" in row:
            errors.append(f"{row.get('dag_id')}: {row['error'].splitlines()[-1]}")
            continue
        if "next" in row:
            got[row["dag_id"]] = row["next"]
        else:
            got[row["dag_id"]] = row
    return got, errors


def main() -> int:
    reference_path, candidate_path = sys.argv[1], pathlib.Path(sys.argv[2])
    reference = {row["dag_id"]: row for row in json.loads(pathlib.Path(reference_path).read_text())}
    got, errors = load_candidate(candidate_path)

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
            if mine is not None and any(mine.get(field) is not None for field in FIELDS):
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
            differences = [
                f"{field}: {row[field]} != {mine.get(field)}"
                for field in FIELDS
                if parse_time(row[field]) != parse_time(mine.get(field))
            ]
            if differences:
                failed += 1
                print(f"MISMATCH {dag_id}: {differences[:3]}")
            else:
                exact += 1
            continue
        start = parse_time(row["next_dagrun_data_interval_start"])
        end = parse_time(row["next_dagrun_data_interval_end"])
        mine_start = parse_time(mine.get("next_dagrun_data_interval_start"))
        mine_end = parse_time(mine.get("next_dagrun_data_interval_end"))
        if (start is None) != (mine_start is None) or (
            start and end and mine_start and mine_end and end - start != mine_end - mine_start
        ):
            failed += 1
            print(
                f"MISMATCH {dag_id}: interval {start}..{end} != {mine_start}..{mine_end}"
            )
        else:
            same_slot = parse_time(row["next_dagrun_create_after"]) == parse_time(
                mine.get("next_dagrun_create_after")
            )
            reference_key = row.get("next_dagrun_partition_key")
            mine_key = mine.get("next_dagrun_partition_key")
            if (reference_key is None) != (mine_key is None) or (
                same_slot and reference_key != mine_key
            ):
                failed += 1
                print(
                    f"MISMATCH {dag_id}: partition key {reference_key} != {mine_key}"
                )
            elif same_slot and parse_time(row["next_dagrun_partition_date"]) != parse_time(
                mine.get("next_dagrun_partition_date")
            ):
                failed += 1
                print(
                    f"MISMATCH {dag_id}: partition date "
                    f"{row['next_dagrun_partition_date']} != {mine.get('next_dagrun_partition_date')}"
                )
            else:
                drifted += 1

    for line in errors[:5]:
        print(f"ERROR {line}")
    print(
        f"next-run: {exact} exact, {drifted} drift-prone within one period, {empty} correctly null, "
        f"{failed} failed, {len(errors)} errors"
    )
    return 0 if not (failed or errors) else 1


if __name__ == "__main__":
    sys.exit(main())
