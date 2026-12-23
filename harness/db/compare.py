#!/usr/bin/env python3
"""Compare a reference-upgraded and a Rust-upgraded metadata database.

Input is the artifact directory written by harness/db/upgrade.sh:

- reference.sql / rust.sql: full `pg_dump --schema-only` dumps, compared exactly.
- types.tsv: table, column, data_type, udt_name from information_schema.
- reference/<table>.csv / rust/<table>.csv: `COPY (select * from t) to stdout with csv header
  null '\\N'` for every table.

Data rules: uuid columns only compare NULL-ness (both upgrades generate fresh UUIDs), timestamp
columns compare within an hour (migrations write now()), every other column compares exactly.
Rows are grouped by their exact columns so the pairing does not depend on row order.
"""
import csv
import datetime
import difflib
import json
import pathlib
import re
import sys
import zlib

TOLERANCE = datetime.timedelta(hours=1)
FAILED = False


def fail(message):
    global FAILED
    FAILED = True
    print(f"FAIL {message}")


def read_tsv(path):
    types = {}
    for line in path.read_text().splitlines():
        table, column, data_type, udt_name = line.split("\t")
        types.setdefault(table, []).append((column, data_type, udt_name))
    return types


def parse_timestamp(value):
    text = value.strip()
    match = re.match(
        r"^(\d{4}-\d\d-\d\d)[ T](\d\d:\d\d:\d\d)(?:\.(\d+))?(?:([+-]\d\d)(?::?(\d\d))?)?$", text
    )
    if not match:
        return None
    date, clock, fraction, hours, minutes = match.groups()
    text = f"{date}T{clock}"
    if fraction:
        text += "." + (fraction + "000000")[:6]
    if hours:
        text += f"{hours}:{minutes or '00'}"
    try:
        parsed = datetime.datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=datetime.timezone.utc)
    return parsed


def read_table(path):
    with path.open(newline="") as handle:
        reader = csv.DictReader(handle)
        return reader.fieldnames, [
            {key: (None if value == "\\N" else value) for key, value in row.items()}
            for row in reader
        ]


UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


def bytea(value):
    if value is None:
        return None
    if value.startswith("\\x"):
        return bytes.fromhex(value[2:])
    return value.encode()


def normalize_serialized_dag(rows):
    """Reduce the non-deterministic parts of a serialized Dag row.

    0101 rewrites dag.deadline to the deadline_alert UUIDs it generated and the dag_hash
    follows them; the UUIDs are random per run, so both sides are reduced to their shape.
    The port's startup sweep also decompresses `data_compressed` into `data` while the
    reference keeps the blob, so a compressed row is compared as its decoded document.
    """
    normalized = []
    for row in rows:
        document = None
        if row.get("data_compressed"):
            try:
                document = json.loads(zlib.decompress(bytea(row["data_compressed"])))
            except (ValueError, zlib.error):
                document = None
        elif row.get("data"):
            try:
                document = json.loads(row["data"])
            except ValueError:
                document = None
        if document is not None:
            deadline = document.get("dag", {}).get("deadline")
            if isinstance(deadline, list) and deadline and all(
                isinstance(item, str) and UUID.match(item) for item in deadline
            ):
                document["dag"]["deadline"] = ["U"] * len(deadline)
                row = dict(row)
                row["dag_hash"] = "H"
            row = dict(row)
            row["data"] = json.dumps(document, sort_keys=True)
            row["data_compressed"] = None
        normalized.append(row)
    return normalized


def compare_table(name, columns, reference, rust):
    if len(reference) != len(rust):
        fail(f"{name}: {len(reference)} reference rows, {len(rust)} Rust rows")
    exact = [column for column, kind in columns if kind == "exact"]
    uuids = [column for column, kind in columns if kind == "uuid"]
    timestamps = [column for column, kind in columns if kind == "timestamp"]

    def key(row):
        return tuple(row[column] for column in exact)

    reference_groups = {}
    for row in reference:
        reference_groups.setdefault(key(row), []).append(row)
    rust_groups = {}
    for row in rust:
        rust_groups.setdefault(key(row), []).append(row)
    for group_key in sorted(
        set(reference_groups) | set(rust_groups),
        key=lambda key: tuple("" if part is None else str(part) for part in key),
    ):
        left = reference_groups.get(group_key, [])
        right = rust_groups.get(group_key, [])
        label = name + " " + "|".join(str(part) for part in group_key)
        if len(left) != len(right):
            fail(f"{label}: {len(left)} reference rows, {len(right)} Rust rows")
            continue
        for column in uuids:
            if sorted(row[column] is None for row in left) != sorted(row[column] is None for row in right):
                fail(f"{label}: uuid column {column} differs in NULL-ness")
        for column in timestamps:
            left_values = sorted(
                (parse_timestamp(row[column]) for row in left if row[column] is not None)
            )
            right_values = sorted(
                (parse_timestamp(row[column]) for row in right if row[column] is not None)
            )
            left_nulls = sum(row[column] is None for row in left)
            right_nulls = sum(row[column] is None for row in right)
            if left_nulls != right_nulls or len(left_values) != len(right_values):
                fail(f"{label}: timestamp column {column} differs in NULL-ness")
                continue
            for before, after in zip(left_values, right_values):
                if before is None or after is None:
                    fail(f"{label}: timestamp column {column} is not parseable")
                    break
                if abs(before - after) > TOLERANCE:
                    fail(f"{label}: timestamp column {column}: {before} vs {after}")
                    break


def main():
    tmp = pathlib.Path(sys.argv[1])
    reference_schema = (tmp / "reference.sql").read_text().splitlines()
    rust_schema = (tmp / "rust.sql").read_text().splitlines()
    if reference_schema != rust_schema:
        print("\n".join(list(difflib.unified_diff(reference_schema, rust_schema, "reference", "rust"))[:60]))
        fail("schema dumps differ")
    else:
        print(f"schema: identical ({sum(1 for line in reference_schema if line.startswith('CREATE TABLE'))} tables)")

    types = read_tsv(tmp / "types.tsv")
    for table, table_columns in types.items():
        reference_path = tmp / "reference" / f"{table}.csv"
        rust_path = tmp / "rust" / f"{table}.csv"
        if not reference_path.exists() or not rust_path.exists():
            fail(f"{table}: missing dump")
            continue
        reference_columns, reference_rows = read_table(reference_path)
        rust_columns, rust_rows = read_table(rust_path)
        if table == "log":
            # The reference CLI records every command in `log` (`cli_migratedb`); the Rust CLI
            # does not port the action logger, which is CLI-wide and outside this unit.
            reference_rows = [
                row for row in reference_rows if not (row.get("event") or "").startswith("cli_")
            ]
            rust_rows = [
                row for row in rust_rows if not (row.get("event") or "").startswith("cli_")
            ]
        if table == "serialized_dag":
            reference_rows = normalize_serialized_dag(reference_rows)
            rust_rows = normalize_serialized_dag(rust_rows)
        if reference_columns != rust_columns:
            fail(f"{table}: columns differ {reference_columns} vs {rust_columns}")
            continue
        kinds = {}
        for column, data_type, udt_name in table_columns:
            if udt_name == "uuid":
                kinds[column] = "uuid"
            elif data_type.startswith("timestamp"):
                kinds[column] = "timestamp"
            else:
                kinds[column] = "exact"
        columns = [(column, kinds.get(column, "exact")) for column in reference_columns]
        compare_table(table, columns, reference_rows, rust_rows)
    print(f"data: {len(types)} tables compared")
    if FAILED:
        print("RESULT: FAIL")
        return 1
    print("RESULT: PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
