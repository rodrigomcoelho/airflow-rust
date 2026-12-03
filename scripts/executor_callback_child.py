"""One executor (sync) callback: the callback row's data on stdin, one JSON line on stdout.

Mirrors `airflow.sdk.execution_time.callback_supervisor.execute_callback`: import the callable
(falling back to the DAG file for the unusual module prefix), decode the kwargs, call it with the
context and report success or the reference's error message.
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
    from airflow._shared.module_loading import import_string
    from airflow.serialization.serialized_objects import BaseSerialization

    data = BaseSerialization.deserialize(request["data"])
    path = data.get("path") or ""
    if not path:
        return {"state": "failed", "output": "Callback path not found."}
    kwargs = data.get("kwargs") or {}
    if data.get("kwargs_encoding") == "serde":
        from airflow.sdk.serde import deserialize

        kwargs = {
            key: value if key == "context" else deserialize(value)
            for key, value in kwargs.items()
        }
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
