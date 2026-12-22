"""One executor (sync) callback: the decoded envelope on stdin, one JSON line on stdout.

The Rust scheduler decodes the stored ExtendedJSON row and passes the callable path, the
serde-encoded kwargs (or the raw legacy kwargs) and the framed context. This child turns the
kwargs into Python objects, imports the callable (loading the DAG file for the unusual module
prefix) and reports success or the reference's error message.
"""
import importlib.util
import json
import sys
from pathlib import Path


def accepts_context(callback) -> bool:
    from inspect import signature

    return "context" in signature(callback).parameters


def main() -> dict:
    request = json.load(sys.stdin)
    path = request.get("path") or ""
    if not path:
        return {"state": "failed", "output": "Callback path not found."}
    if request.get("kwargs_encoding") == "serde":
        from airflow.sdk.serde import deserialize

        kwargs = {
            key: deserialize(value) for key, value in (request.get("args") or {}).items()
        }
        if "context" in request:
            kwargs["context"] = request["context"]
    else:
        from airflow.serialization.serialized_objects import BaseSerialization

        legacy_kwargs = request.get("legacy_kwargs")
        kwargs = (
            BaseSerialization.deserialize(legacy_kwargs) if legacy_kwargs is not None else {}
        )
        kwargs = kwargs or {}
    from airflow._shared.module_loading import import_string

    module_path, name = path.rsplit(".", 1)
    if module_path.startswith("unusual_prefix_"):
        dags_folder = request.get("dags_folder") or ""
        relative = request.get("relative_fileloc") or ""
        file = Path(dags_folder) / relative
        spec = importlib.util.spec_from_file_location(module_path, file)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        callback = getattr(module, name)
    else:
        callback = import_string(path)
    context = kwargs.get("context")
    try:
        if accepts_context(callback):
            result = callback(**kwargs)
        else:
            result = callback(**{key: value for key, value in kwargs.items() if key != "context"})
        if callable(result):
            from airflow._shared.module_loading import accepts_keyword_args

            if accepts_keyword_args(result):
                result = result(context=context) if accepts_context(result) else result()
            else:
                result = result(context)
    except Exception as error:  # noqa: BLE001 - the row carries the reference's message
        return {
            "state": "failed",
            "output": f"Callback execution failed: {type(error).__name__}: {error}",
        }
    return {"state": "success"}


if __name__ == "__main__":
    print(json.dumps(main()))
