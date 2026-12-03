"""Compare the import errors and warnings the two dag-processors wrote."""

from __future__ import annotations

import json
import pathlib
import re
import sys

# The duplicate warning names whichever file was parsed first; both implementations order their
# queue differently (mtime vs discovery order), so the name is not part of the contract.
QUOTED_FILE = re.compile(r"'[^']*\.py'")


def main() -> int:
    reference, native = sys.argv[1], sys.argv[2]
    failures = 0

    def load(prefix: str, suffix: str) -> list:
        return json.loads(pathlib.Path(f"{prefix}-{suffix}.json").read_text())

    errors_reference = load(reference, "errors")
    errors_native = load(native, "errors")
    key = lambda row: (row["bundle_name"], row["filename"], row["source_reference"])
    if sorted(errors_reference, key=key) != sorted(errors_native, key=key):
        for want in sorted(errors_reference, key=key):
            got = next((row for row in errors_native if key(row) == key(want)), None)
            if got is None:
                print(f"missing import_error {key(want)}")
                failures += 1
            elif got["stacktrace"] != want["stacktrace"]:
                print(f"stacktrace differs for {key(want)}")
                failures += 1
    print(f"errors: {len(errors_native)} rows")

    def warnings(rows: list) -> dict:
        return {
            (row["dag_id"], row["warning_type"]): QUOTED_FILE.sub("'<file>'", row["message"])
            for row in rows
        }

    want_warnings = warnings(load(reference, "warnings"))
    got_warnings = warnings(load(native, "warnings"))
    for key in sorted(set(want_warnings) | set(got_warnings)):
        if want_warnings.get(key) != got_warnings.get(key):
            print(f"warning {key}: {want_warnings.get(key)!r} != {got_warnings.get(key)!r}")
            failures += 1
    print(f"warnings: {len(got_warnings)} rows")

    print(f"errors/warnings: {failures} difference(s)")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
