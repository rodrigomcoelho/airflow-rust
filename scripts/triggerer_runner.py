"""Long-lived trigger runner for the native triggerer.

One process hosts many triggers on a single asyncio loop. The Rust parent frames JSON commands
on stdin (start, create, cancel, response, shutdown) and reads JSON records on stdout (heartbeat,
event, callback, failed, finished, request). User and provider code is imported only here, never in
the parent.
"""

import asyncio
import concurrent.futures
import contextvars
import importlib
import inspect
import itertools
import json
import os
import queue
import signal
import socket
import sys
import threading
import time
import traceback
from datetime import datetime, timezone

_protocol_lock = threading.Lock()

# The trigger whose code is running, attached to each SDK request so the Rust parent can
# resolve its task instance and team. asyncio tasks inherit the value set in run_trigger.
_current_trigger_id = contextvars.ContextVar("trigger_id", default=None)

# A busy triggerer may log far faster than its disk writes: lines wait in this queue
# (thread, not the event loop) and are dropped with a count once the bounds are reached.
# The per-trigger bound keeps one noisy trigger from pushing out the lines of the others.
LOG_QUEUE_LIMIT = int(os.environ.get("RUST_TRIGGERER_LOG_QUEUE_LIMIT", "8192"))
LOG_PER_TRIGGER_LIMIT = int(os.environ.get("RUST_TRIGGERER_LOG_PER_TRIGGER_LIMIT", "256"))


class TriggerLogRouter:
    """Render trigger logs and hand each line to the Rust parent over a Unix socket.

    The reference supervisor owns this routing: its trigger runner sends JSON log lines and
    the parent writes each one to the file of the trigger that logged it
    (``triggerer_job_runner.py:1183-1227``). Here the runner renders the line with the same
    processors (so the file format and the secret masking are the reference ones) and the
    Rust parent owns the files. Rendering happens on a writer thread: a slow disk or a full
    queue never blocks the asyncio loop.
    """

    def __init__(self, path):
        self.path = path
        self.lock = threading.Lock()
        self.send_lock = threading.Lock()
        self.local = threading.local()
        self.queue = queue.Queue()
        self.queued = 0
        self.pending = {}
        self.dropped = {}
        self.sock = None
        self.writer = None
        self.render_trigger = None
        if path:
            try:
                self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                self.sock.connect(path)
            except OSError as error:
                self.sock = None
                self._fallback(error)
        if self.sock is None:
            return
        self.writer = threading.Thread(target=self._drain, name="trigger-logs", daemon=True)
        self.writer.start()
        try:
            self._configure()
        except Exception:
            traceback.print_exc()
            self.sock = None

    def _fallback(self, error):
        print(
            f"trigger logs: {error}; log lines go to stderr instead",
            file=sys.stderr,
            flush=True,
        )

    def _configure(self):
        from airflow.sdk.log import configure_logging

        # The supervisor's own configuration: masking included, output rendered by us.
        configure_logging(json_output=True, output=self)

    # The logging pipeline renders into this binary stream.
    def write(self, data):
        if isinstance(data, str):
            data = data.encode()
        # A record may arrive in several writes (the final writer adds its newline
        # separately): buffer per thread until the line is complete.
        buffer = getattr(self.local, "buffer", b"") + data
        while b"\n" in buffer:
            line, buffer = buffer.split(b"\n", 1)
            if line:
                self._enqueue(line)
        self.local.buffer = buffer

    def flush(self):
        pass

    def _enqueue(self, line):
        trigger_id = _current_trigger_id.get()
        if trigger_id is None:
            # No trigger context (import time, a thread without the context variable): the
            # triggerer's own log, never the file of some other trigger.
            sys.stderr.write(line.decode("utf-8", "replace") + "\n")
            return
        with self.lock:
            if (
                self.queued >= LOG_QUEUE_LIMIT
                or self.pending.get(trigger_id, 0) >= LOG_PER_TRIGGER_LIMIT
            ):
                self.dropped[trigger_id] = self.dropped.get(trigger_id, 0) + 1
                return
            self.queued += 1
            self.pending[trigger_id] = self.pending.get(trigger_id, 0) + 1
        self.queue.put((trigger_id, line))

    def close(self, trigger_id):
        """The trigger is over: every line before this marker is written, then the file."""
        if self.writer is None:
            return
        with self.lock:
            self.queued += 1
        self.queue.put((trigger_id, None))

    def _drain(self):
        while True:
            item = self.queue.get()
            if item is None:
                return
            trigger_id, line = item
            try:
                if line is None:
                    self._close(trigger_id)
                else:
                    self._send({"id": trigger_id, "line": line.decode("utf-8", "replace")})
            finally:
                with self.lock:
                    self.queued -= 1
                    if line is not None:
                        left = self.pending.get(trigger_id, 1) - 1
                        if left > 0:
                            self.pending[trigger_id] = left
                        else:
                            self.pending.pop(trigger_id, None)

    def _close(self, trigger_id):
        with self.lock:
            dropped = self.dropped.pop(trigger_id, 0)
            self.pending.pop(trigger_id, None)
        if dropped:
            self._render_dropped(trigger_id, dropped)
        self._send({"id": trigger_id, "close": True})

    def _render_dropped(self, trigger_id, count):
        import structlog
        from airflow.sdk.log import logging_processors

        self.render_trigger = trigger_id
        try:
            logger = structlog.wrap_logger(
                structlog.BytesLogger(_DroppedSink(self)),
                processors=logging_processors(json_output=True),
            ).bind()
            logger.warning("%d trigger log lines were dropped", count)
        except Exception:
            traceback.print_exc()
        finally:
            self.render_trigger = None

    def _send(self, record):
        data = (json.dumps(record, separators=(",", ":")) + "\n").encode()
        with self.send_lock:
            sock = self.sock
            if sock is None:
                if "line" in record:
                    sys.stderr.write(record["line"] + "\n")
                return
            try:
                sock.sendall(data)
            except OSError as error:
                self.sock = None
                self._fallback(error)

    def stop(self):
        """Best effort: flush what is queued before the process exits."""
        if self.writer is None:
            return
        self.queue.put(None)
        self.writer.join(timeout=5)


class _DroppedSink:
    """Final writer of the dropped-lines warning: sends it as the trigger's last line."""

    def __init__(self, router):
        self.router = router

    def write(self, data):
        if isinstance(data, bytes):
            data = data.decode("utf-8", "replace")
        for line in data.splitlines():
            if line:
                self.router._send({"id": self.router.render_trigger, "line": line})

    def flush(self):
        pass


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


def is_asset_watcher(trigger):
    """`isinstance(trigger_instance, BaseEventTrigger)`: only event triggers watch assets."""
    from airflow.triggers.base import BaseEventTrigger

    return isinstance(trigger, BaseEventTrigger)


def emit(record):
    text = json.dumps(record, separators=(",", ":")) + "\n"
    with _protocol_lock:
        try:
            _protocol_out.write(text)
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


def build_task_instance(raw):
    """The generated `TaskInstance` model the supervisor sends for a deferred task."""
    from airflow.api_fastapi.execution_api.datamodels.taskinstance import (
        TaskInstance as TaskInstanceDTO,
    )

    return TaskInstanceDTO.model_validate(raw)


def build_runtime_ti(raw, dag_data, dag_run_data):
    """`TriggerRunnerSupervisor.create_runtime_ti` (`triggerer_job_runner.py:1516-1532`)."""
    from airflow.api_fastapi.execution_api.datamodels.taskinstance import DagRun as DRDataModel
    from airflow.api_fastapi.execution_api.datamodels.taskinstance import (
        TaskInstance as TaskInstanceDTO,
    )
    from airflow.sdk.api.datamodels._generated import TIRunContext
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance
    from airflow.serialization.serialized_objects import DagSerialization

    ti = TaskInstanceDTO.model_validate(raw)
    task = DagSerialization.from_dict(dag_data).get_task(ti.task_id)
    return RuntimeTaskInstance.model_construct(
        **ti.model_dump(exclude_unset=True),
        task=task,
        _ti_context_from_server=TIRunContext.model_construct(
            dag_run=DRDataModel(**dag_run_data),
            max_tries=task.retries,
        ),
    )


class TriggerComms:
    """`SUPERVISOR_COMMS` for trigger code: every SDK call is one id-tagged request on the pipe.

    The Rust parent answers requests from the metadata database. Sync calls block only the
    calling thread (the response is resolved by the stdin reader thread, never by the event
    loop), async calls await a future, and requests are independent so a slow lookup never
    blocks the event loop or another trigger.
    """

    def __init__(self, loop):
        self.loop = loop
        self.ids = itertools.count()
        self.pending = {}
        self.lock = threading.Lock()
        self.decoder = None

    def _decode(self, body):
        if body is None:
            return None
        if self.decoder is None:
            # 3.4.1 names the runner-bound union ToTriggerRunner; the 3.4.0 SDK the packaged
            # harness runs has ToTask for the same result models.
            from airflow.sdk.execution_time import comms

            from pydantic import TypeAdapter

            union = getattr(comms, "ToTriggerRunner", None) or comms.ToTask
            self.decoder = TypeAdapter(union)
        result = self.decoder.validate_python(body)
        if getattr(result, "type", None) == "ErrorResponse":
            from airflow.sdk.exceptions import AirflowRuntimeError

            raise AirflowRuntimeError(error=result)
        self._mask(result)
        return result

    @staticmethod
    def _mask(result):
        """Secrets in logs: the reference supervisor masks results before handing them over."""
        from airflow.sdk.log import mask_secret

        kind = getattr(result, "type", None)
        if kind == "VariableResult" and getattr(result, "value", None):
            mask_secret(result.value, result.key)
        elif kind == "ConnectionResult":
            if getattr(result, "password", None):
                mask_secret(result.password)
            if getattr(result, "extra", None):
                mask_secret(result.extra)

    def _mask_secret(self, msg):
        from airflow.sdk.log import mask_secret

        mask_secret(msg.value, msg.name)

    def _request(self, msg, future):
        request_id = next(self.ids)
        with self.lock:
            self.pending[request_id] = future
        try:
            body = msg.model_dump(mode="json")
        except AttributeError:
            body = dict(msg)
        emit(
            {
                "type": "request",
                "id": request_id,
                "trigger_id": _current_trigger_id.get(),
                "body": body,
            }
        )
        return request_id

    def send(self, msg):
        if getattr(msg, "type", None) == "MaskSecret":
            self._mask_secret(msg)
            return None
        try:
            on_loop = asyncio.get_running_loop() is self.loop
        except RuntimeError:
            on_loop = False
        if on_loop:
            # Never block the loop: a sync call on it needs a greenback portal.
            try:
                import greenback

                return greenback.await_(self.asend(msg))
            except ImportError as error:
                raise RuntimeError(
                    "You are trying to make a synchronous SDK call from a trigger on the "
                    "triggerer's asyncio event loop, and greenback is not available; use the "
                    "async API instead."
                ) from error
            except RuntimeError as error:
                if "portal" in str(error).lower():
                    raise RuntimeError(
                        "You are trying to make a synchronous SDK call from a trigger on the "
                        "triggerer's asyncio event loop without a greenback portal; use the "
                        "async API instead."
                    ) from error
                raise
        future = concurrent.futures.Future()
        self._request(msg, future)
        return self._decode(future.result())

    async def asend(self, msg):
        if getattr(msg, "type", None) == "MaskSecret":
            self._mask_secret(msg)
            return None
        try:
            current = asyncio.get_running_loop()
        except RuntimeError:
            current = None
        if current is not None and current is not self.loop:
            # A foreign loop (async_to_sync and friends): bridge to the runner's loop.
            relay = asyncio.run_coroutine_threadsafe(self.asend(msg), self.loop)
            return await asyncio.wrap_future(relay)
        future = self.loop.create_future()
        request_id = self._request(msg, future)
        try:
            return self._decode(await future)
        except asyncio.CancelledError:
            # A cancelled wait must not leave an entry the response would resolve into.
            with self.lock:
                self.pending.pop(request_id, None)
            raise

    @staticmethod
    def _resolve_async(future, body):
        # The future may have been cancelled meanwhile: setting it would raise.
        if not future.done():
            future.set_result(body)

    @staticmethod
    def _reject_async(future, error):
        if not future.done():
            future.set_exception(error)

    def resolve(self, record):
        """Called by the stdin reader thread for one response record."""
        with self.lock:
            future = self.pending.pop(record.get("id"), None)
        if future is None:
            return
        error = record.get("error")
        if isinstance(future, asyncio.Future):
            try:
                if error is not None:
                    self.loop.call_soon_threadsafe(
                        self._reject_async, future, RuntimeError(str(error))
                    )
                else:
                    self.loop.call_soon_threadsafe(
                        self._resolve_async, future, record.get("body")
                    )
            except RuntimeError:
                # The loop is already closed: nothing can be waiting any more.
                pass
            return
        if error is not None:
            future.set_exception(RuntimeError(str(error)))
        else:
            future.set_result(record.get("body"))

    def fail_all(self, reason):
        with self.lock:
            pending, self.pending = self.pending, {}
        for future in pending.values():
            if isinstance(future, asyncio.Future):
                try:
                    self.loop.call_soon_threadsafe(
                        self._reject_async, future, RuntimeError(reason)
                    )
                except RuntimeError:
                    pass
            elif not future.done():
                future.set_exception(RuntimeError(reason))


class _SubscriberOverflow(Exception):
    """A subscriber fell behind its queue bound: the reference force-fails it too."""


class _End:
    pass


_END = _End()


def _force_put(queue, item):
    """Deliver a terminal item even to a full queue, dropping its oldest event."""
    while True:
        try:
            queue.put_nowait(item)
            return
        except asyncio.QueueFull:
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:
                return


class SharedStreamManager:
    """`airflow.triggers.shared_stream.SharedStreamManager`, fast path.

    One poll task per shared key drives the trigger class's `open_shared_stream`;
    each subscriber gets its own bounded queue and converts the raw events with
    its own `filter_shared_stream`. Ack mode (a trigger overriding
    `create_shared_stream_producer`) is not supported by the native triggerer.
    """

    def __init__(self, max_queue, cohort_grace_period):
        self.groups = {}
        self.max_queue = max_queue
        self.cohort_grace_period = cohort_grace_period

    def subscribe(self, trigger_id, trigger, key):
        group = self.groups.get(key)
        if group is None:
            _, kwargs = trigger.serialize()
            group = _SharedStreamGroup(self, key, type(trigger), kwargs)
            self.groups[key] = group
            group.start()
        return group.subscribe(trigger_id)

    async def unsubscribe(self, trigger_id, key):
        group = self.groups.get(key)
        if group is None:
            return
        group.unsubscribe(trigger_id)
        if group.empty():
            # Evict before awaiting the stop: a subscriber arriving meanwhile
            # must build a fresh group, never attach to a dying one.
            self.groups.pop(key, None)
            await group.stop()

    async def stop_all(self):
        groups = list(self.groups.values())
        self.groups.clear()
        for group in groups:
            await group.stop()


class _SharedStreamGroup:
    def __init__(self, manager, key, trigger_class, kwargs):
        self.manager = manager
        self.key = key
        self.trigger_class = trigger_class
        self.kwargs = kwargs
        self.queues = {}
        self.failed = set()
        self.task = None

    def start(self):
        self.task = asyncio.create_task(self._poll())

    async def _poll(self):
        try:
            if self.manager.cohort_grace_period:
                await asyncio.sleep(self.manager.cohort_grace_period)
            async for event in self.trigger_class.open_shared_stream(self.kwargs):
                for trigger_id, queue in list(self.queues.items()):
                    try:
                        queue.put_nowait(event)
                    except asyncio.QueueFull:
                        # Bounded memory: the subscriber fails on its next read.
                        self.failed.add(trigger_id)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            for queue in list(self.queues.values()):
                _force_put(queue, error)
        finally:
            for queue in list(self.queues.values()):
                _force_put(queue, _END)
            if self.manager.groups.get(self.key) is self:
                self.manager.groups.pop(self.key, None)

    def subscribe(self, trigger_id):
        queue = asyncio.Queue(maxsize=self.manager.max_queue)
        self.queues[trigger_id] = queue
        return self._iterate(trigger_id, queue)

    async def _iterate(self, trigger_id, queue):
        while True:
            if trigger_id in self.failed:
                self.failed.discard(trigger_id)
                raise _SubscriberOverflow(
                    "shared stream subscriber queue overflowed"
                )
            item = await queue.get()
            if item is _END:
                return
            if isinstance(item, BaseException):
                raise item
            yield item

    def unsubscribe(self, trigger_id):
        self.queues.pop(trigger_id, None)
        self.failed.discard(trigger_id)

    def empty(self):
        return not self.queues

    async def stop(self):
        if self.task is None:
            return
        self.task.cancel()
        try:
            await self.task
        except asyncio.CancelledError:
            pass


class Runner:
    def __init__(self, job_id, on_kill_timeout, comms, logs):
        self.job_id = job_id
        self.on_kill_timeout = on_kill_timeout
        self.comms = comms
        self.logs = logs
        from airflow.configuration import conf

        self.shared_streams = SharedStreamManager(
            max_queue=conf.getint(
                "triggerer", "shared_stream_subscriber_queue_size", fallback=1024
            ),
            cohort_grace_period=conf.getfloat(
                "triggerer", "shared_stream_cohort_grace_period", fallback=0.0
            ),
        )
        self.triggers = {}
        self.trigger_cache = {}
        self.legacy = {}
        self.stopping = False

    @staticmethod
    def bind_log_context(trigger_id, ti=None):
        """`run_trigger`'s context fields, which the reference merges into every log line.

        The trigger id itself is not bound: the parent routes with it and 3.4.1 pops it
        before writing the file. Callers that are not a long-lived task (the constructor)
        clear the context again once the task has copied it.
        """
        import structlog

        fields = {"ti_id": None, "dag_id": None, "task_id": None, "run_id": None,
                  "try_number": None, "map_index": None}
        if ti is not None:
            fields = {
                "ti_id": str(ti.get("id")),
                "dag_id": ti.get("dag_id"),
                "task_id": ti.get("task_id"),
                "run_id": ti.get("run_id"),
                "try_number": ti.get("try_number"),
                "map_index": ti.get("map_index"),
            }
        structlog.contextvars.bind_contextvars(**fields)
        return _current_trigger_id.set(trigger_id)

    @staticmethod
    def clear_log_context(token):
        import structlog

        _current_trigger_id.reset(token)
        structlog.contextvars.clear_contextvars()

    def finish(self, trigger_id):
        """Close the trigger's log file before the parent may resume its task."""
        self.logs.close(trigger_id)
        emit({"type": "finished", "id": trigger_id})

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

    async def run_trigger(self, trigger_id, trigger, timeout_after, context=None):
        token = _current_trigger_id.set(trigger_id)
        shared_key = None
        try:
            # A portal lets the SDK's sync calls yield to the loop while they wait.
            try:
                import greenback

                await greenback.ensure_portal()
            except ImportError:
                pass
            if context is not None:
                trigger.render_template_fields(context=context)
            event_stream = trigger.run()
            from airflow.triggers.base import BaseEventTrigger

            if isinstance(trigger, BaseEventTrigger):
                try:
                    key = trigger.shared_stream_key()
                except Exception:
                    traceback.print_exc()
                    key = None
                if key is not None:
                    if (
                        type(trigger).create_shared_stream_producer
                        is not BaseEventTrigger.create_shared_stream_producer
                    ):
                        raise NotImplementedError(
                            "shared stream ack mode is not supported by the native triggerer"
                        )
                    shared_key = key
                    event_stream = trigger.filter_shared_stream(
                        self.shared_streams.subscribe(trigger_id, trigger, key)
                    )
            async for event in event_stream:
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
            if shared_key is not None:
                try:
                    await self.shared_streams.unsubscribe(trigger_id, shared_key)
                except Exception:
                    traceback.print_exc()
            # cleanup() may still make SDK calls: keep the trigger id until it ends.
            try:
                await trigger.cleanup()
            except Exception:
                traceback.print_exc()
            _current_trigger_id.reset(token)

    async def run_callback(self, trigger_id, callback_path, kwargs):
        token = _current_trigger_id.set(trigger_id)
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
        finally:
            _current_trigger_id.reset(token)

    def track(self, trigger_id, task):
        """Own a task and report its end exactly once, even when it is cancelled before its
        first step (a coroutine cancelled before starting never runs its finally)."""
        self.triggers[trigger_id] = task
        task.add_done_callback(lambda done: self.on_done(trigger_id, done))

    def on_done(self, trigger_id, task):
        if self.triggers.get(trigger_id) is task:
            del self.triggers[trigger_id]
        self.legacy.pop(trigger_id, None)
        self.finish(trigger_id)

    async def create(self, command):
        trigger_id = command["id"]
        if trigger_id in self.triggers:
            print(f"trigger {trigger_id} had insertion attempted twice", file=sys.stderr, flush=True)
            return
        # The constructor, the runtime TI and its template context run here, before the trigger
        # task starts: they may already make SDK calls or log, so bind the trigger id and its
        # context for all of them. The task copies the context on creation.
        token = self.bind_log_context(trigger_id, command.get("ti"))
        try:
            try:
                import greenback

                await greenback.ensure_portal()
            except ImportError:
                pass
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
                    context = None
                    raw_ti = command.get("ti")
                    if raw_ti:
                        if command.get("start_from_trigger") and command.get("dag_data"):
                            trigger.task_instance = build_runtime_ti(
                                raw_ti, command["dag_data"], command.get("dag_run_data") or {}
                            )
                            context = trigger.task_instance.get_template_context()
                        else:
                            trigger.task_instance = build_task_instance(raw_ti)
                    trigger.trigger_id = trigger_id
                    trigger.triggerer_job_id = self.job_id
                    timeout_after = parse_timeout(command.get("timeout_after"))
                    trigger.timeout_after = timeout_after
                    watched_assets = command.get("watched_assets")
                    if watched_assets and is_asset_watcher(trigger):
                        # `triggerer_job_runner.py:1538-1541`: a watcher gets the state store
                        # accessors of the assets it watches, through the SDK requests.
                        from airflow.sdk.definitions.asset import Asset
                        from airflow.sdk.execution_time.context import AssetStateStoreAccessors

                        trigger.asset_state_store = AssetStateStoreAccessors(
                            inlets=[
                                Asset(name=asset["name"], uri=asset["uri"])
                                for asset in watched_assets
                            ]
                        )
                    task = asyncio.create_task(
                        self.run_trigger(trigger_id, trigger, timeout_after, context)
                    )
            except BaseException:
                # A trigger module that raises SystemExit (or anything else) at import must fail
                # only its own trigger, never end the shared runner. A template that cannot render
                # fails only this trigger too, with its traceback.
                emit({"type": "failed", "id": trigger_id, "traceback": traceback.format_exc()})
                self.finish(trigger_id)
                return
            self.track(trigger_id, task)
        finally:
            self.clear_log_context(token)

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
        await self.shared_streams.stop_all()


async def block_watchdog(threshold):
    """`TriggerRunner.block_watchdog`: warn when the shared event loop is blocked too long."""
    interval = max(threshold / 2.0, 0.01)
    while True:
        started = time.monotonic()
        await asyncio.sleep(interval)
        blocked = time.monotonic() - started - interval
        if blocked > threshold:
            print(
                f"trigger runner event loop is blocked for {blocked:.2f}s "
                f"(threshold {threshold:.2f}s)",
                file=sys.stderr,
                flush=True,
            )


def start_stdin_reader(loop, commands, comms):
    def read():
        for line in sys.stdin:
            try:
                record = json.loads(line)
            except ValueError:
                record = None
            if isinstance(record, dict) and record.get("type") == "response":
                comms.resolve(record)
            else:
                loop.call_soon_threadsafe(commands.put_nowait, line)
        comms.fail_all("the trigger runner lost its parent")
        loop.call_soon_threadsafe(commands.put_nowait, None)

    threading.Thread(target=read, daemon=True).start()


async def main():
    protect_stdout()
    loop = asyncio.get_running_loop()
    commands = asyncio.Queue()
    comms = TriggerComms(loop)
    start_stdin_reader(loop, commands, comms)
    first = await commands.get()
    if first is None:
        return 0
    command = json.loads(first)
    if command.get("type") != "start":
        print(f"expected a start command, got {command!r}", file=sys.stderr, flush=True)
        return 1
    logs = TriggerLogRouter(command.get("log_socket"))
    runner = Runner(
        job_id=command.get("job_id"),
        on_kill_timeout=float(command.get("on_kill_timeout", 30.0)),
        comms=comms,
        logs=logs,
    )
    threshold = float(command.get("blocked_warning_threshold") or 0.0)
    watchdog = asyncio.create_task(block_watchdog(threshold)) if threshold > 0 else None

    from airflow.sdk.execution_time import task_runner

    task_runner.SUPERVISOR_COMMS = comms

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
        if watchdog is not None:
            watchdog.cancel()
        await runner.shutdown()
        logs.stop()
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
