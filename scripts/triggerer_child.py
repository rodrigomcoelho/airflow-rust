"""Minimal payload shim for the native triggerer.

Reads one JSON command on stdin and imports the user trigger or callback class plus only the SDK
serde payload helpers. The parent decrypted the stored kwargs in Rust; this script inflates the
serde (or legacy BaseSerialization) envelope, runs the user code and writes one JSON record per
yielded event or callback result. It does not frame done/error lines: an uncaught exception exits
non-zero so the Rust parent submits the failure from stderr, and a clean exit without a yielded
event is the trigger's "done".
"""

import asyncio
import importlib
import inspect
import json
import sys
import traceback


class InvalidCallbackPathError(TypeError):
    """Same shape as `airflow.triggers.callback.InvalidCallbackPathError` for tracebacks."""


InvalidCallbackPathError.__module__ = "airflow.triggers.callback"


def import_string(dotted_path):
    """`airflow._shared.module_loading.import_string` without importing Airflow."""
    try:
        module_path, class_name = dotted_path.rsplit(".", 1)
    except ValueError:
        raise ImportError(f"{dotted_path} doesn't look like a module path")
    module = importlib.import_module(module_path)
    try:
        return getattr(module, class_name)
    except AttributeError:
        raise ImportError(f'Module "{module_path}" does not define a "{class_name}" attribute/class')


def load_kwargs(raw):
    from airflow.sdk.serde import deserialize

    try:
        return deserialize(raw)
    except (ImportError, KeyError, AttributeError, TypeError):
        from airflow.serialization.serialized_objects import BaseSerialization

        return BaseSerialization.deserialize(raw)


def qualname(cls):
    return f"{cls.__module__}.{cls.__qualname__}"


def emit(record):
    print(json.dumps(record, separators=(",", ":")), flush=True)


def accepts_context(callback):
    try:
        signature = inspect.signature(callback)
    except (ValueError, TypeError):
        return True
    params = signature.parameters
    return "context" in params or any(
        param.kind == inspect.Parameter.VAR_KEYWORD for param in params.values()
    )


def validate_callback(callback, callback_path):
    if not callable(callback):
        raise InvalidCallbackPathError(
            f"The callback path {callback_path!r} does not resolve to a callable."
        )
    if not (inspect.iscoroutinefunction(callback) or hasattr(callback, "__await__")):
        raise InvalidCallbackPathError(
            f"The callback path {callback_path!r} does not resolve to a coroutine function or "
            f"an awaitable callable; refusing to run it on the triggerer."
        )


async def run_trigger(classpath, kwargs):
    from airflow.sdk.serde import serialize

    trigger = import_string(classpath)(**kwargs)
    async for event in trigger.run():
        state = getattr(event, "task_instance_state", None)
        record = {
            "mro": [qualname(cls) for cls in type(event).__mro__],
            "payload": serialize(getattr(event, "payload", None)),
        }
        if state is not None:
            record["state"] = getattr(state, "value", str(state))
        emit({"event": record})


async def run_callback(callback_path, kwargs):
    from airflow.sdk.serde import serialize

    try:
        callback = import_string(callback_path)
        validate_callback(callback, callback_path)
        context = kwargs.pop("context", None)
        if accepts_context(callback) and context is not None:
            result = await callback(**kwargs, context=context)
        else:
            result = await callback(**kwargs)
    except Exception as error:
        emit(
            {
                "callback": {
                    "ok": False,
                    "error": {
                        "mro": [qualname(cls) for cls in type(error).__mro__],
                        "message": str(error),
                        "traceback": str(traceback.format_exception(error)),
                    },
                }
            }
        )
        return
    emit({"callback": {"ok": True, "result": serialize(result)}})


def main():
    command = json.loads(sys.stdin.readline())
    kwargs = load_kwargs(command["kwargs"])
    if command.get("mode") == "callback":
        asyncio.run(run_callback(command["callback_path"], kwargs))
    else:
        asyncio.run(run_trigger(command["classpath"], kwargs))


if __name__ == "__main__":
    main()
