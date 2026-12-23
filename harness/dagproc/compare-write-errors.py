"""Compare the rows one Dag's serialization failure leaves under the two dag-processors."""

from __future__ import annotations

import json
import pathlib
import re
import sys

# Wall-clock columns, as in compare-daemon.py.
UNSTABLE = {"last_parsed_time", "last_parse_duration"}
NEXT = {
    "next_dagrun",
    "next_dagrun_data_interval_start",
    "next_dagrun_data_interval_end",
    "next_dagrun_create_after",
    "next_dagrun_partition_key",
    "next_dagrun_partition_date",
}
PATH = re.compile(r"(?:/[\w.\-]+)+\.py")


def strip_ids(value: object) -> object:
    if isinstance(value, dict):
        return {key: strip_ids(item) for key, item in value.items() if key != "id"}
    if isinstance(value, list):
        return [strip_ids(item) for item in value]
    return value


def load(prefix: str, suffix: str) -> list:
    return json.loads(pathlib.Path(f"{prefix}-{suffix}.json").read_text())


def reason(stacktrace: str | None) -> str:
    """The final exception line without its class prefix and 3.4.1's serialize wrapper.

    The two implementations raise from different stacks, so only the reason itself is the
    contract; file paths inside it are masked.
    """
    text = PATH.sub("<path>", stacktrace or "").strip()
    if not text:
        return ""
    lines = [
        line for line in text.splitlines() if line and not line.startswith("(Background")
    ]
    line = lines[-1] if lines else ""
    _, separator, message = line.partition(": ")
    if not separator:
        message = line
    if message.startswith("Failed to serialize DAG '"):
        _, _, message = message.partition(": ")
    return message


def main() -> int:
    reference, native = sys.argv[1], sys.argv[2]
    failures = 0

    def by_dag_id(prefix: str, suffix: str) -> dict:
        return {row["dag_id"]: row for row in load(prefix, suffix)}

    want = by_dag_id(reference, "dag")
    got = by_dag_id(native, "dag")
    if set(want) != set(got):
        print(f"dag rows: {sorted(want)} != {sorted(got)}")
        failures += 1
    for dag_id in sorted(set(want) & set(got)):
        for column, value in want[dag_id].items():
            other = got[dag_id][column]
            if column in UNSTABLE:
                continue
            if column == "asset_expression":
                if strip_ids(value) != strip_ids(other):
                    print(f"{dag_id}.asset_expression differs")
                    failures += 1
                continue
            if column in NEXT:
                if (value is None) != (other is None):
                    print(f"{dag_id}.{column}: null-ness changed")
                    failures += 1
                continue
            if value != other:
                print(f"{dag_id}.{column}: {value!r} != {other!r}")
                failures += 1
    print(f"dag: {len(got)} rows")

    want = by_dag_id(reference, "serialized")
    got = by_dag_id(native, "serialized")
    if want != got:
        print(f"serialized_dag: {want} != {got}")
        failures += 1
    print(f"serialized_dag: {len(got)} rows")

    want = load(reference, "errors")
    got = load(native, "errors")
    key = lambda row: (row["bundle_name"], row["filename"], row["source_reference"])
    if sorted(map(key, want)) != sorted(map(key, got)):
        print(f"import_error: {sorted(map(key, want))} != {sorted(map(key, got))}")
        failures += 1
    for want_row, got_row in zip(sorted(want, key=key), sorted(got, key=key)):
        if reason(want_row["stacktrace"]) != reason(got_row["stacktrace"]):
            print(
                f"import_error {key(want_row)}: reason {reason(want_row['stacktrace'])!r} "
                f"!= {reason(got_row['stacktrace'])!r}"
            )
            failures += 1
    print(f"import_error: {len(got)} rows")

    # Known difference: a NUL byte in a jsonb value. 3.4.1 loses the whole file - no `dag` or
    # `serialized_dag` row ever becomes visible - and a later attempt can even leave a misleading
    # import error (a foreign key violation from the aborted session, the first attempt's NUL
    # error is swallowed). The native processor rolls back only the bad Dag, keeps the good one
    # and records the real import error.
    want = load(reference, "nul-dag")
    want_serialized = load(reference, "nul-serialized")
    want_errors = load(reference, "nul-errors")
    got = load(native, "nul-dag")
    got_errors = load(native, "nul-errors")
    if want or want_serialized:
        print(f"nul: 3.4.1 now writes {want} / {want_serialized}, update the known difference")
        failures += 1
    elif [row["dag_id"] for row in got] != ["write_nul_good"] or len(got_errors) != 1:
        print(f"nul: native wrote {got} and {got_errors}")
        failures += 1
    else:
        reference_reason = "no error row"
        if want_errors:
            trace = want_errors[0]["stacktrace"] or ""
            reference_reason = next(
                (
                    line
                    for line in trace.splitlines()
                    if line.startswith(("psycopg.", "sqlalchemy."))
                ),
                reason(trace),
            )
        print(
            f"nul known difference: 3.4.1 has 0 dags ({reference_reason}), "
            f"native has 1 dag and 1 import error ({reason(got_errors[0]['stacktrace'])})"
        )

    print(f"write errors: {failures} difference(s)")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
