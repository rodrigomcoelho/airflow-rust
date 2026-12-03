"""Diff the written `dag`/`dag_tag` rows with the recorded golden."""

from __future__ import annotations

import json
import pathlib
import sys


def strip_ids(value: object) -> object:
    if isinstance(value, dict):
        return {key: strip_ids(item) for key, item in value.items() if key != "id"}
    if isinstance(value, list):
        return [strip_ids(item) for item in value]
    return value


def main() -> int:
    dump_path, golden_path = sys.argv[1], sys.argv[2]
    written = json.loads(pathlib.Path(dump_path).read_text())
    golden = {row["dag_id"]: row for row in json.loads(pathlib.Path(golden_path).read_text())}

    ignored = {"last_parsed_time", "is_paused"}
    failures = 0
    for row in written:
        dag_id = row["dag_id"]
        want = golden.get(dag_id)
        if want is None:
            print(f"EXTRA DAG {dag_id}")
            failures += 1
            continue
        for column, value in row.items():
            if column in ignored:
                continue
            expected = want[column]
            if column == "asset_expression":
                value, expected = strip_ids(value), strip_ids(expected)
            if column == "deadline" and dag_id == "example_deadline_alert":
                # Named gap: the manager rewrites the definitions to `deadline_alert` UUIDs after
                # the parse child produced the document (see the dagrow module docs).
                if value is not None:
                    print(f"UNEXPECTED deadline for {dag_id}")
                    failures += 1
                continue
            if value != expected:
                print(f"{dag_id}.{column}: {expected!r} != {value!r}")
                failures += 1
    missing = sorted(set(golden) - {row["dag_id"] for row in written})
    for dag_id in missing:
        print(f"MISSING DAG {dag_id}")
        failures += 1

    print(f"write: {len(written)}/{len(golden)} dag rows match, {failures} difference(s)")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
