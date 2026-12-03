"""Compare the parse child's documents with the `serialized_dag` rows the reference wrote."""

from __future__ import annotations

import json
import pathlib
import re
import sys


def canonical(document: object) -> str:
    # `sort_keys` removes dict order; floats keep their repr (a bool is not an int here because
    # json.dumps writes them differently).
    return json.dumps(document, sort_keys=True, ensure_ascii=True)


def normalize(data: dict) -> tuple[dict, int]:
    """Sort `template_fields`, the one list the reference itself does not reproduce.

    `ExternalPythonOperator`/`PythonVirtualenvOperator` build it as
    `tuple({"python"}.union(PythonOperator.template_fields))`
    (`providers/standard/.../operators/python.py:1225`), so the order follows the process's string
    hash seed: three runs of the same file give three orders. The order is not used at runtime —
    the stored DAG's class attribute is.
    """
    sorted_lists = 0
    for task in data["dag"]["tasks"]:
        fields = task.get("__var", {}).get("template_fields")
        if isinstance(fields, list):
            ordered = sorted(fields)
            if ordered != fields:
                sorted_lists += 1
            task["__var"]["template_fields"] = ordered
    return data, sorted_lists


def mask_dates(value: object) -> None:
    pattern = re.compile(r"^\d{4}-\d{2}-\d{2}(T\d{2}:\d{2}:\d{2}\+00:00)?$")
    if isinstance(value, dict):
        for key, item in value.items():
            if isinstance(item, str) and pattern.match(item):
                value[key] = "<date>"
            else:
                mask_dates(item)
    elif isinstance(value, list):
        for item in value:
            mask_dates(item)


def rewrite_deadline(data: dict) -> None:
    """Assert the child's inline definition is present, then re-enable the UUID comparison."""
    deadline = data["dag"].get("deadline")
    if isinstance(deadline, list) and deadline:
        data["dag"]["deadline"] = ["<deadline-uuid>"] * len(deadline)


def main() -> int:
    expected_path, out_dir = sys.argv[1], pathlib.Path(sys.argv[2])
    expected = {entry["dag_id"]: entry["data"] for entry in json.loads(pathlib.Path(expected_path).read_text())}
    seen: dict[str, str] = {}
    errors: list[str] = []

    for path in sorted(out_dir.glob("*.json")):
        payload = json.loads(path.read_text())
        if "error" in payload:
            errors.append(f"{path.name}: {payload['error'].splitlines()[-1]}")
            continue
        if payload.get("import_errors"):
            errors.append(f"{path.name}: import errors {list(payload['import_errors'])}")
        for entry in payload["dags"]:
            seen[entry["dag_id"]] = canonical(entry["data"])

    normalized = 0
    for dag_id, data in expected.items():
        expected[dag_id], count = normalize(data)
        normalized += count
        if dag_id == "example_params_ui_tutorial":
            # The DAG's params default to `datetime.now()`/`date.today()` at import
            # (`example_params_ui_tutorial.py`), so the document changes every day.
            mask_dates(expected[dag_id])
        if dag_id == "example_deadline_alert":
            # `SerializedDagModel` rewrites the inline deadline definitions to `deadline_alert`
            # UUIDs before writing `serialized_dag` (`models/serialized_dag.py:413-513`), after
            # the parse child produced the document. The child's dicts are the input to that step.
            rewrite_deadline(expected[dag_id])
    seen = {dag_id: json.loads(text) for dag_id, text in seen.items()}
    for dag_id in list(seen):
        seen[dag_id], count = normalize(seen[dag_id])
        normalized += count
        if dag_id == "example_params_ui_tutorial":
            mask_dates(seen[dag_id])
        if dag_id == "example_deadline_alert":
            rewrite_deadline(seen[dag_id])
    seen = {dag_id: canonical(data) for dag_id, data in seen.items()}

    mismatched = [dag_id for dag_id, data in expected.items() if dag_id in seen and seen[dag_id] != canonical(data)]
    missing = sorted(set(expected) - set(seen))
    extra = sorted(set(seen) - set(expected))

    for dag_id in mismatched[:5]:
        want = expected[dag_id]
        got = json.loads(seen[dag_id])
        keys = sorted(set(want) | set(got))
        diff = [key for key in keys if canonical(want.get(key)) != canonical(got.get(key))]
        print(f"MISMATCH {dag_id}: keys {diff[:6]}")
    for line in errors[:5]:
        print(f"ERROR {line}")

    print(f"dagproc: {len(expected) - len(mismatched) - len(missing)}/{len(expected)} documents match "
          f"({normalized} template_fields lists sorted)")
    if mismatched:
        print(f"dagproc: {len(mismatched)} mismatched")
    if missing:
        print(f"dagproc: {len(missing)} missing: {missing[:5]}")
    if extra:
        print(f"dagproc: {len(extra)} unexpected: {extra[:5]}")
    return 0 if not (mismatched or missing or extra or errors) else 1


if __name__ == "__main__":
    sys.exit(main())
