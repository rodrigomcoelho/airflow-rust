"""Compare the tables before and after the native dag-processor ran on the seed."""

from __future__ import annotations

import json
import pathlib
import sys

# Wall-clock and computed-per-run columns. `next_dagrun*` is compared by shape, not value: the
# native run happens minutes after the reference one, so delta/`*/1` slots move.
UNSTABLE = {"last_parsed_time", "last_parse_duration"}
NEXT = {
    "next_dagrun",
    "next_dagrun_data_interval_start",
    "next_dagrun_data_interval_end",
    "next_dagrun_create_after",
    "next_dagrun_partition_key",
    "next_dagrun_partition_date",
}


def strip_ids(value: object) -> object:
    if isinstance(value, dict):
        return {key: strip_ids(item) for key, item in value.items() if key != "id"}
    if isinstance(value, list):
        return [strip_ids(item) for item in value]
    return value


def load(prefix: str) -> tuple[list, list, list, int, list]:
    return (
        json.loads(pathlib.Path(f"{prefix}-dag.json").read_text()),
        json.loads(pathlib.Path(f"{prefix}-hashes.json").read_text()),
        json.loads(pathlib.Path(f"{prefix}-versions.json").read_text()),
        int(pathlib.Path(f"{prefix}-codes.txt").read_text().strip()),
        json.loads(pathlib.Path(f"{prefix}-warnings.json").read_text()),
    )


def main() -> int:
    before = load(sys.argv[1])
    after = load(sys.argv[2])
    failures = 0

    rows_before = {row["dag_id"]: row for row in before[0]}
    rows_after = {row["dag_id"]: row for row in after[0]}
    if set(rows_before) != set(rows_after):
        print("dag rows changed set:", sorted(set(rows_before) ^ set(rows_after))[:5])
        failures += 1
    for dag_id, before_row in rows_before.items():
        after_row = rows_after.get(dag_id)
        if after_row is None:
            continue
        for column, value in before_row.items():
            if column in UNSTABLE:
                continue
            if column == "asset_expression":
                value = strip_ids(value)
                after_value = strip_ids(after_row[column])
                if value != after_value:
                    print(f"{dag_id}.asset_expression differs")
                    failures += 1
                continue
            if column in NEXT:
                if (value is None) != (after_row[column] is None):
                    print(f"{dag_id}.{column}: null-ness changed")
                    failures += 1
                continue
            if value != after_row[column]:
                print(f"{dag_id}.{column}: {value!r} -> {after_row[column]!r}")
                failures += 1

    hashes_before = {row["dag_id"]: row for row in before[1]}
    hashes_after = {row["dag_id"]: row for row in after[1]}
    # A DAG whose import computes `now()` serialises a different document every parse, and an
    # in-place update is the correct outcome while no task instance is pinned.
    time_varying = {"example_params_ui_tutorial"}
    for dag_id, row in hashes_before.items():
        mine = hashes_after.get(dag_id)
        if mine is None:
            print(f"serialized_dag lost {dag_id}")
            failures += 1
            continue
        if mine["version"] != row["version"]:
            print(f"{dag_id}: version {row['version']} -> {mine['version']}")
            failures += 1
        if dag_id not in time_varying and mine["dag_hash"] != row["dag_hash"]:
            print(f"{dag_id}: hash changed on an unchanged document")
            failures += 1

    versions = after[2]
    expected = len(before[2])  # the seed's version count; the reference image decides it
    if len(versions) != expected:
        print(f"dag_version has {len(versions)} rows, expected {expected}")
        failures += 1
    doubled = [row for row in versions if row["version_number"] != 1]
    if doubled:
        print(f"unexpected new versions: {doubled[:3]}")
        failures += 1
    if after[3] != before[3]:
        print(f"dag_code has {after[3]} rows, expected {before[3]}")
        failures += 1

    warnings_before = {(row["dag_id"], row["warning_type"]): row["message"] for row in before[4]}
    warnings_after = {(row["dag_id"], row["warning_type"]): row["message"] for row in after[4]}
    for key in sorted(set(warnings_before) | set(warnings_after)):
        if warnings_before.get(key) != warnings_after.get(key):
            print(f"warning {key}: {warnings_before.get(key)!r} -> {warnings_after.get(key)!r}")
            failures += 1

    print(
        f"daemon: {len(rows_after)} dags, {len(hashes_after)} hashes, {len(versions)} versions, "
        f"{len(warnings_after)} warnings, {failures} difference(s)"
    )
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
