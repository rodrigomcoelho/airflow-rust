"""Compare two dumps of the asset-watcher tables, phase by phase.

Trigger ids and asset-event ids are local to one side, so every row is keyed by what it means:
a trigger by (classpath, decrypted kwargs), an event by its asset and payload, a queue row by
the target Dag and the event content it points at. Trigger kwargs are Fernet tokens: they are
decrypted with the stack key before comparing, never compared as text.
"""

from __future__ import annotations

import difflib
import json
import os
import sys

from cryptography.fernet import Fernet, MultiFernet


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


def canonical(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def fernet() -> MultiFernet:
    keys = [key for key in os.environ.get("FERNET_KEY", "").split(",") if key]
    if not keys:
        raise SystemExit("FERNET_KEY is required to decrypt trigger kwargs")
    return MultiFernet([Fernet(key.encode()) for key in keys])


def decrypt(stored: str, multi: MultiFernet):
    if stored.startswith("{"):
        return json.loads(stored)
    return json.loads(multi.decrypt(stored.encode()))


def event_content(row: dict) -> dict:
    return {
        key: row[key]
        for key in (
            "asset",
            "extra",
            "source_task_id",
            "source_dag_id",
            "source_run_id",
            "source_map_index",
            "partition_key",
        )
    }


def normalize(raw: dict[str, str], multi: MultiFernet) -> dict[str, list[str]]:
    triggers = json.loads(raw.get("trigger") or "[]")
    trigger_key: dict[int, str] = {}
    trigger_rows = []
    for row in triggers:
        key = f"{row['classpath']}|{canonical(decrypt(row['kwargs'], multi))}"
        trigger_key[row["id"]] = key
        trigger_rows.append(canonical({"key": key, "queue": row["queue"], "team": row["team_name"]}))

    watchers = json.loads(raw.get("asset_watcher") or "[]")
    events = json.loads(raw.get("asset_event") or "[]")
    event_by_id = {row["id"]: canonical(event_content(row)) for row in events}
    queue = json.loads(raw.get("asset_dag_run_queue") or "[]")
    dags = json.loads(raw.get("dag") or "[]")

    return {
        "trigger": sorted(trigger_rows),
        "asset_watcher": sorted(
            canonical([row["asset"], row["name"], trigger_key.get(row["trigger_id"])])
            for row in watchers
        ),
        "asset_event": sorted(event_by_id.values()),
        "asset_dag_run_queue": sorted(
            canonical([row["target_dag_id"], event_by_id.get(row["asset_event_id"])])
            for row in queue
        ),
        "dag": sorted(canonical([row["dag_id"], row["is_paused"]]) for row in dags),
    }


def main() -> int:
    reference = normalize(sections(sys.argv[1]), fernet())
    native = normalize(sections(sys.argv[2]), fernet())
    failures = 0
    for name in sorted(set(reference) | set(native)):
        left, right = reference.get(name, []), native.get(name, [])
        if left == right:
            continue
        failures += 1
        print(f"DIFF {name}", file=sys.stderr)
        for line in difflib.unified_diff(left, right, "reference", "native", lineterm=""):
            print(line, file=sys.stderr)
    print(f"watchers: {len(reference)} section(s), {failures} difference(s)")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
