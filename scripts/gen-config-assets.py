#!/usr/bin/env python3
"""Generate crates/airflow-config/assets from the pinned reference.

- options.txt: the known option inventory, exactly as `airflow config list` prints it with values
  hidden. It is a schema artifact: which sections and keys exist is fixed by the provider set the
  reference image ships (ADR-009).
- defaults.json: core defaults and types, from config_templates/config.yml (the authoritative file).

Re-run after bumping the reference or changing the provider set.
"""
import json
import pathlib
import subprocess

import yaml

ROOT = pathlib.Path(__file__).resolve().parent.parent
ASSETS = ROOT / "crates" / "airflow-config" / "assets"
CONFIG_YML = ROOT / "reference/airflow/airflow-core/src/airflow/config_templates/config.yml"


def main() -> None:
    ASSETS.mkdir(parents=True, exist_ok=True)

    listing = subprocess.run(
        [
            "docker", "compose", "-p", "airflow-original",
            "-f", "compose.reference.yaml", "-f", "compose.harness.yaml",
            "exec", "-T", "airflow-apiserver", "airflow", "config", "list",
        ],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    (ASSETS / "options.txt").write_text(listing.stdout)

    core = yaml.safe_load(CONFIG_YML.read_text())
    defaults = {
        section: {
            key: {"default": option.get("default"), "type": option.get("type")}
            for key, option in (body.get("options") or {}).items()
        }
        for section, body in core.items()
    }
    (ASSETS / "defaults.json").write_text(json.dumps(defaults, indent=1, sort_keys=True) + "\n")

    print(f"options.txt: {len(listing.stdout.splitlines())} lines")
    print(f"defaults.json: {sum(len(v) for v in defaults.values())} core options")


if __name__ == "__main__":
    main()
