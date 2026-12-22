"""Minimal Python side of one executor callback: load the user module/callable and invoke it.

The Rust scheduler resolves the path/module/file, chooses the kwargs/context call mode and
formats every error. This child only reports raw signature metadata and exception type/message,
inflates serde or legacy kwargs and runs the one callable mode requested on its JSON-line pipe.
"""
import importlib
import importlib.util
import inspect
import json
import os
import sys

RESPONSE_PREFIX = "\x1e"
PROTOCOL_IN = sys.stdin
PROTOCOL_OUT = sys.stdout


def emit(record):
    PROTOCOL_OUT.write("\n" + RESPONSE_PREFIX + json.dumps(record, separators=(",", ":")) + "\n")
    PROTOCOL_OUT.flush()


def error_record(error):
    return {"error": {"type": type(error).__name__, "message": str(error)}}


def signature_metadata(value):
    try:
        signature = inspect.signature(value)
    except (ValueError, TypeError):
        return None
    return [[parameter.name, int(parameter.kind)] for parameter in signature.parameters.values()]


def decode_kwargs(request):
    if request.get("kwargs_encoding") == "serde":
        from airflow.sdk.serde import deserialize

        kwargs = {key: deserialize(value) for key, value in (request.get("args") or {}).items()}
        if "context" in request:
            kwargs["context"] = request["context"]
        return kwargs
    legacy_kwargs = request.get("legacy_kwargs")
    if legacy_kwargs is None:
        return {}
    from airflow.serialization.serialized_objects import BaseSerialization

    return BaseSerialization.deserialize(legacy_kwargs) or {}


def load(request, state):
    module_path = request["module_path"]
    file = request.get("file")
    if file is not None:
        spec = importlib.util.spec_from_file_location(module_path, file)
        if spec is None:
            return {"status": "spec_missing"}
        if spec.loader is None:
            return {"status": "loader_missing"}
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    else:
        module = importlib.import_module(module_path)
    callback = getattr(module, request["attribute"])
    kwargs = decode_kwargs(request)
    state["callback"] = callback
    state["kwargs"] = kwargs
    return {"ok": True, "signature": signature_metadata(callback)}


def invoke(mode, state):
    if mode.startswith("callback_"):
        kwargs = state["kwargs"]
        without_context = {key: value for key, value in kwargs.items() if key != "context"}
        if mode == "callback_context":
            result = state["callback"](**kwargs)
        else:
            result = state["callback"](**without_context)
        if callable(result):
            state["result"] = result
            return {"result": "callable", "signature": signature_metadata(result)}
        return {"result": "done"}
    result = state["result"]
    context = state["kwargs"].get("context", {})
    if mode == "result_keyword_context":
        result(context=context)
    elif mode == "result_no_args":
        result()
    else:
        result(context)
    return {"result": "done"}


def main():
    sys.stdin = open(os.devnull, "r", encoding="utf-8")
    state = {}
    for line in PROTOCOL_IN:
        request = json.loads(line)
        try:
            if request.get("op") == "load":
                response = load(request, state)
            else:
                response = invoke(request["mode"], state)
        except Exception as error:
            response = error_record(error)
        emit(response)


if __name__ == "__main__":
    main()
