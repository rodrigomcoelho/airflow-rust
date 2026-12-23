#!/usr/bin/env python3
"""Generate crates/airflow-db/assets/upgrade.sql from the pinned reference image.

The asset is the per-revision SQL of the Airflow metadata migration chain, from the
squashed 2.6.2 base to the 3.4.1 head, exactly as the reference's Alembic environment
renders it in offline mode (`airflow db migrate --show-sql-only`). `airflow db migrate`
runs it one revision per transaction (env.py sets `transaction_per_migration=True`), so
the Rust port splits the asset on the `-- Running upgrade A -> B` markers and executes
each segment in its own transaction.

Post-processing:
- BEGIN/COMMIT (the offline wrapper) and the `UPDATE alembic_version` lines are dropped:
  the Rust port writes the version row itself, in the same transaction as the segment.
- structlog lines (the CLI action log warns when it cannot reach the database) and
  trailing whitespace are dropped.

Revisions whose offline SQL is not equivalent to the online run are hand-ported; their
generated segment stays here as reference (the Rust side overrides it, see
crates/airflow-db/src/upgrade.rs and docs/research/schema-migrations.md).

Usage: python3 scripts/gen-db-upgrade-sql.py
"""
import pathlib
import re
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
ASSET = ROOT / "crates" / "airflow-db" / "assets" / "upgrade.sql"
IMAGE = "apache/airflow:3.4.1"
BASE = "4bc4d934e2bc"
HEAD = "b4f1a7d2c903"

IN_CONTAINER = r"""
from alembic import command
from airflow.utils.db import _get_alembic_config
config = _get_alembic_config()
command.upgrade(config, "{base}:{head}", sql=True)
""".format(base=BASE, head=HEAD)


def generate() -> str:
    result = subprocess.run(
        [
            "docker", "run", "--rm", "--entrypoint", "python3.13",
            "-e", "AIRFLOW_HOME=/tmp/airflow-gen",
            "-e", "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg://airflow:airflow@localhost/airflow",
            "-e", "AIRFLOW__CORE__FERNET_KEY=46BKJoQYlPPOexq0OhDZnIlNepKFf87WFwLbfzqDDho=",
            IMAGE, "-c", IN_CONTAINER,
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout


def clean(raw: str) -> str:
    lines = []
    for line in raw.splitlines():
        if line in ("BEGIN;", "COMMIT;"):
            continue
        if line.startswith("UPDATE alembic_version SET "):
            continue
        # structlog lines carry a leading ISO timestamp.
        if re.match(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d", line):
            continue
        lines.append(line.rstrip())
    text = "\n".join(lines)
    return re.sub(r"\n{3,}", "\n\n", text).strip("\n") + "\n"


def main() -> int:
    asset = clean(generate())
    markers = re.findall(r"^-- Running upgrade (\S+) -> (\S+)$", asset, re.MULTILINE)
    if len(markers) != 149 or markers[0][0] != BASE or markers[-1][1] != HEAD:
        print(f"unexpected chain: {len(markers)} markers", file=sys.stderr)
        return 1
    if any(before[1] != after[0] for before, after in zip(markers, markers[1:])):
        print("chain is not linear", file=sys.stderr)
        return 1
    ASSET.write_text(asset)
    print(f"{ASSET.relative_to(ROOT)}: {len(markers)} revisions, {len(asset.splitlines())} lines")
    return 0


if __name__ == "__main__":
    sys.exit(main())
