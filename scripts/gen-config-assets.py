#!/usr/bin/env python3
"""Generate crates/airflow-config/assets from the pinned reference.

- options.txt: the known option inventory, exactly as `airflow config list` prints it with values
  hidden. It is a schema artifact: which sections and keys exist is fixed by the provider set the
  reference image ships (ADR-009).
- defaults.json: core defaults and types, from config_templates/config.yml (the authoritative file).
- default_cfg.txt: the default `airflow.cfg` written by `airflow config list` on a fresh home, with
  placeholders for AIRFLOW_HOME and the three generated secrets.

Re-run after bumping the reference or changing the provider set.
"""
import json
import pathlib
import subprocess

import yaml

ROOT = pathlib.Path(__file__).resolve().parent.parent
ASSETS = ROOT / "crates" / "airflow-config" / "assets"
CONFIG_YML = ROOT / "reference/airflow/airflow-core/src/airflow/config_templates/config.yml"
TEMPLATE_HOME = "/tmp/__AIRFLOW_HOME__"
TEMPLATE_MARKERS = {
    "fernet_key": "@@FERNET_KEY@@",
    "secret_key": "@@SECRET_KEY@@",
    "jwt_secret": "@@JWT_SECRET@@",
}


def reference_default_cfg() -> str:
    script = (
        f"rm -rf {TEMPLATE_HOME} && mkdir -p {TEMPLATE_HOME} && "
        f"AIRFLOW_HOME={TEMPLATE_HOME} AIRFLOW_CONFIG={TEMPLATE_HOME}/airflow.cfg "
        "AIRFLOW__CORE__FERNET_KEY=placeholder "
        f"python3.13 -m airflow config list >/dev/null && cat {TEMPLATE_HOME}/airflow.cfg"
    )
    result = subprocess.run(
        [
            "docker", "compose", "-p", "airflow-original",
            "-f", "compose.reference.yaml", "-f", "compose.harness.yaml",
            "exec", "-T", "airflow-apiserver", "bash", "-c", script,
        ],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    text = result.stdout.replace(TEMPLATE_HOME, "@@AIRFLOW_HOME@@")
    lines = []
    for line in text.splitlines(keepends=True):
        for key, marker in TEMPLATE_MARKERS.items():
            if line.startswith(f"{key} = "):
                line = f"{key} = {marker}\n"
        lines.append(line)
    text = "".join(lines)
    expected = {"@@AIRFLOW_HOME@@": 6, **{marker: 1 for marker in TEMPLATE_MARKERS.values()}}
    for marker, count in expected.items():
        if text.count(marker) != count:
            raise SystemExit(f"default_cfg.txt: expected {count} of {marker}, got {text.count(marker)}")
    return text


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
    template = reference_default_cfg()
    (ASSETS / "default_cfg.txt").write_text(template)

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
    print(f"default_cfg.txt: {len(template.encode())} bytes")
    print(f"defaults.json: {sum(len(v) for v in defaults.values())} core options")


if __name__ == "__main__":
    main()
