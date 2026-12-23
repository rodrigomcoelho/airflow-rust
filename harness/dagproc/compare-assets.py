"""Compare two dumps of the Dag processor's asset tables, phase by phase.

`dag.asset_expression` carries the `asset.id` the writer injects, and ids depend on the
insertion order of the whole batch, which differs between the reference (document order) and
the native writer (sorted for lock order). The expression is therefore compared with every id
resolved to its asset key through that side's own `asset_id` section, which still proves the
id points at the right asset and that the key order matches.
"""

from __future__ import annotations

import difflib
import json
import re
import sys


def sections(path: str) -> dict[str, str]:
    out: dict[str, list[str]] = {}
    current: str | None = None
    with open(path) as handle:
        for line in handle:
            line = line.rstrip("\n")
            if line.startswith("== "):
                current = line[3:]
                out[current] = []
            elif current is not None:
                out[current].append(line)
    return {name: "\n".join(lines) for name, lines in out.items()}


def id_map(raw: str) -> dict[int, str]:
    return {row["id"]: row["key"] for row in json.loads(raw or "[]")}


def normalize_expressions(raw: str, ids: dict[int, str]) -> str:
    rows = json.loads(raw or "[]")
    for row in rows:
        text = row["text"]
        if text is None:
            continue
        text = re.sub(
            r'"id":\s*(\d+)',
            lambda match: f'"id": "{ids.get(int(match.group(1)), match.group(1))}"',
            text,
        )
        # The reference stores Python's `json.dumps` spacing, the native writer the compact
        # form: compare the parsed value, not the text.
        row["text"] = json.loads(text)
    return json.dumps(rows, sort_keys=True)


def main() -> int:
    reference = sections(sys.argv[1])
    native = sections(sys.argv[2])
    failures = 0
    for name in sorted(set(reference) | set(native)):
        if name == "asset_id":
            continue
        left, right = reference.get(name), native.get(name)
        if name == "dag asset_expression":
            left = normalize_expressions(left, id_map(reference.get("asset_id", "[]")))
            right = normalize_expressions(right, id_map(native.get("asset_id", "[]")))
        if left == right:
            continue
        failures += 1
        print(f"DIFF {name}", file=sys.stderr)
        for line in difflib.unified_diff(
            (left or "").splitlines(), (right or "").splitlines(), "reference", "native", lineterm=""
        ):
            print(line, file=sys.stderr)
    print(f"assets: {len(reference)} section(s), {failures} difference(s)")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
