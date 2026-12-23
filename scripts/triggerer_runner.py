"""Long-lived trigger runner for the native triggerer.

One process hosts many triggers on a single asyncio loop. The Rust parent frames JSON commands
on stdin (start, create, cancel, shutdown) and reads JSON records on stdout (heartbeat, event,
callback, failed, finished). User and provider code is imported only here, never in the parent.
"""

import asyncio
import importlib
import inspect
import json
import os
import signal
import sys
import threading
import traceback
from datetime import datetime, timezone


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
    try:
        _protocol_out.write(json.dumps(record, separators=(",", ":")) + "\n")
        _protocol_out.flush()
    except (BrokenPipeError, ValueError):
        # The parent is gone (SIGKILL): stdin EOF is already ending the runner.
        pass


# The parent reads records from fd 1; user code must never write there.
_protocol_out = sys.stdout


def protect_stdout():
    """Keep the protocol pipe private: user prints go to stderr (worker_zygote.py does the same)."""
    global _protocol_out
    _protocol_out = os.fdopen(os.dup(1), "w", buffering=1)
    os.dup2(2, 1)
    sys.stdout = sys.stderr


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


def parse_timeout(value):
    if not value:
        return None
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value, tz=timezone.utc)
    moment = datetime.fromisoformat(value)
    return moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)


class Runner:
    def __init__(self, job_id, on_kill_timeout):
        self.job_id = job_id
        self.on_kill_timeout = on_kill_timeout
        self.triggers = {}
        self.trigger_cache = {}
        self.legacy = {}
        self.stopping = False

    def emit_event(self, trigger_id, event):
        from airflow.sdk.serde import serialize

        state = getattr(event, "task_instance_state", None)
        payload = getattr(event, "payload", None)
        try:
            encoded = serialize(payload)
        except Exception as error:
            # The parent fails the task through __fail__ with this reason.
            emit(
                {
                    "type": "event_error",
                    "id": trigger_id,
                    "reason": "Could not resume the task: the event payload could not be serialized",
                    "error": f"{type(error).__name__}: {error}",
                }
            )
            return
        record = {
            "type": "event",
            "id": trigger_id,
            "mro": [qualname(cls) for cls in type(event).__mro__],
            "payload": encoded,
        }
        if state is not None:
            record["state"] = getattr(state, "value", str(state))
            xcoms = getattr(event, "xcoms", None)
            if xcoms is not None:
                try:
                    json.dumps(xcoms)
                    record["xcoms"] = xcoms
                except (TypeError, ValueError) as error:
                    # Keep the end event: the task still ends, only the XComs are dropped.
                    record["xcoms_error"] = f"{type(error).__name__}: {error}"
        elif self.legacy.get(trigger_id):
            # Only a task whose stored next_kwargs uses the legacy encoding needs it.
            try:
                from airflow.serialization.serialized_objects import BaseSerialization

                record["legacy_payload"] = BaseSerialization.serialize(payload, strict=True)
            except Exception as error:
                record["legacy_error"] = f"{type(error).__name__}: {error}"
        emit(record)

    def get_trigger_by_classpath(self, classpath):
        if classpath not in self.trigger_cache:
            from airflow.triggers.base import BaseTrigger

            trigger_class = import_string(classpath)
            # `classpath` comes from a deferred-task payload: never instantiate an arbitrary
            # importable callable in the runner.
            if not (isinstance(trigger_class, type) and issubclass(trigger_class, BaseTrigger)):
                raise TypeError(
                    f"The trigger classpath {classpath!r} does not resolve to a "
                    f"{BaseTrigger.__module__}.{BaseTrigger.__qualname__} subclass; "
                    f"refusing to load it."
                )
            self.trigger_cache[classpath] = trigger_class
        return self.trigger_cache[classpath]

    async def run_trigger(self, trigger_id, trigger, timeout_after):
        try:
            async for event in trigger.run():
                self.emit_event(trigger_id, event)
        except asyncio.CancelledError as error:
            reason = error.args[0] if error.args else None
            expired = timeout_after is not None and timeout_after < datetime.now(timezone.utc)
            if expired:
                print(f"trigger {trigger_id} cancelled due to timeout", file=sys.stderr, flush=True)
            elif reason == "user":
                print(f"trigger {trigger_id} cancelled by user action", file=sys.stderr, flush=True)
                try:
                    await asyncio.wait_for(trigger.on_kill(), timeout=self.on_kill_timeout)
                except TimeoutError:
                    print(f"trigger {trigger_id} on_kill() timed out", file=sys.stderr, flush=True)
                except asyncio.CancelledError:
                    pass
                except Exception:
                    print(f"trigger {trigger_id} on_kill() raised", file=sys.stderr, flush=True)
                    traceback.print_exc()
            raise
        except Exception:
            emit({"type": "failed", "id": trigger_id, "traceback": traceback.format_exc()})
        finally:
            try:
                await trigger.cleanup()
            except Exception:
                traceback.print_exc()

    async def run_callback(self, trigger_id, callback_path, kwargs):
        try:
            from airflow.sdk.serde import serialize

            callback = import_string(callback_path)
            validate_callback(callback, callback_path)
            context = kwargs.pop("context", None)
            if accepts_context(callback) and context is not None:
                result = await callback(**kwargs, context=context)
            else:
                result = await callback(**kwargs)
            emit({"type": "callback", "id": trigger_id, "ok": True, "result": serialize(result)})
        except Exception as error:
            emit(
                {
                    "type": "callback",
                    "id": trigger_id,
                    "ok": False,
                    "error": {
                        "mro": [qualname(cls) for cls in type(error).__mro__],
                        "message": str(error),
                        "traceback": str(traceback.format_exception(error)),
                    },
                }
            )

    def track(self, trigger_id, task):
        """Own a task and report its end exactly once, even when it is cancelled before its
        first step (a coroutine cancelled before starting never runs its finally)."""
        self.triggers[trigger_id] = task
        task.add_done_callback(lambda done: self.on_done(trigger_id, done))

    def on_done(self, trigger_id, task):
        if self.triggers.get(trigger_id) is task:
            del self.triggers[trigger_id]
        self.legacy.pop(trigger_id, None)
        emit({"type": "finished", "id": trigger_id})

    async def create(self, command):
        trigger_id = command["id"]
        if trigger_id in self.triggers:
            print(f"trigger {trigger_id} had insertion attempted twice", file=sys.stderr, flush=True)
            return
        try:
            kwargs = load_kwargs(command["kwargs"])
            self.legacy[trigger_id] = bool(command.get("legacy_event"))
            if command.get("mode") == "callback":
                task = asyncio.create_task(
                    self.run_callback(trigger_id, command["callback_path"], kwargs)
                )
            else:
                # Loading the class can be expensive; let the other triggers run.
                await asyncio.sleep(0)
                trigger_class = self.get_trigger_by_classpath(command["classpath"])
                await asyncio.sleep(0)
                trigger = trigger_class(**kwargs)
                trigger.trigger_id = trigger_id
                trigger.triggerer_job_id = self.job_id
                timeout_after = parse_timeout(command.get("timeout_after"))
                trigger.timeout_after = timeout_after
                task = asyncio.create_task(self.run_trigger(trigger_id, trigger, timeout_after))
        except BaseException:
            # A trigger module that raises SystemExit (or anything else) at import must fail
            # only its own trigger, never end the shared runner.
            emit({"type": "failed", "id": trigger_id, "traceback": traceback.format_exc()})
            emit({"type": "finished", "id": trigger_id})
            return
        self.track(trigger_id, task)

    async def handle(self, command):
        kind = command.get("type")
        if kind == "create":
            await self.create(command)
        elif kind == "cancel":
            task = self.triggers.get(command["id"])
            if task is not None and not task.done():
                task.cancel(command.get("reason"))
        elif kind == "shutdown":
            self.stopping = True

    async def heartbeat(self):
        while True:
            emit({"type": "heartbeat"})
            await asyncio.sleep(1)

    async def shutdown(self):
        tasks = list(self.triggers.values())
        for task in tasks:
            task.cancel("shutdown")
        if tasks:
            await asyncio.wait(tasks, timeout=self.on_kill_timeout)


def start_stdin_reader(loop, commands):
    def read():
        for line in sys.stdin:
            loop.call_soon_threadsafe(commands.put_nowait, line)
        loop.call_soon_threadsafe(commands.put_nowait, None)

    threading.Thread(target=read, daemon=True).start()


async def main():
    protect_stdout()
    loop = asyncio.get_running_loop()
    commands = asyncio.Queue()
    start_stdin_reader(loop, commands)
    first = await commands.get()
    if first is None:
        return 0
    command = json.loads(first)
    if command.get("type") != "start":
        print(f"expected a start command, got {command!r}", file=sys.stderr, flush=True)
        return 1
    runner = Runner(
        job_id=command.get("job_id"),
        on_kill_timeout=float(command.get("on_kill_timeout", 30.0)),
    )
    def stop(*_):
        runner.stopping = True
        commands.put_nowait(None)

    for signum in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(signum, stop)
    heartbeat = asyncio.create_task(runner.heartbeat())
    try:
        while not runner.stopping:
            line = await commands.get()
            if line is None:
                runner.stopping = True
                break
            try:
                command = json.loads(line)
            except json.JSONDecodeError:
                print(f"ignoring malformed command: {line!r}", file=sys.stderr, flush=True)
                continue
            await runner.handle(command)
    finally:
        heartbeat.cancel()
        await runner.shutdown()
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
