"""Custom triggers for the triggerer harness.

Each trigger appends a line to ``$TRIGGER_FIXTURE_DIR/markers.log`` so the harness can see what
ran in which process, independent of the task state.
"""

from __future__ import annotations

import asyncio
import os
import time
from pathlib import Path

from airflow.triggers.base import BaseEventTrigger, BaseTrigger, TriggerEvent


def marker(name: str) -> None:
    directory = Path(os.environ.get("TRIGGER_FIXTURE_DIR", "/tmp/trigger_fixture"))
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / "markers.log").open("a") as handle:
        handle.write(f"{name}\n")


class MultiEventTrigger(BaseTrigger):
    """Yields several events: the runner must stay alive after the first one."""

    def __init__(self, events: int = 2):
        super().__init__()
        self.events = events

    def serialize(self):
        return ("trigger_fixtures.MultiEventTrigger", {"events": self.events})

    async def run(self):
        for index in range(self.events):
            marker(f"multi-event-{index}")
            yield TriggerEvent({"event": index})
            await asyncio.sleep(0.1)

    async def cleanup(self):
        marker("multi-cleanup")

    async def on_kill(self):
        marker("multi-on-kill")


class SleepTrigger(BaseTrigger):
    """Never yields: exercises trigger timeout and user cancellation."""

    def __init__(self, name: str = "sleep"):
        super().__init__()
        self.name = name

    def serialize(self):
        return ("trigger_fixtures.SleepTrigger", {"name": self.name})

    async def run(self):
        marker(f"{self.name}-start")
        await asyncio.sleep(3600)
        yield TriggerEvent({})

    async def cleanup(self):
        marker(f"{self.name}-cleanup")

    async def on_kill(self):
        marker(f"{self.name}-on-kill")


class BlockingTrigger(BaseTrigger):
    """Blocks the shared event loop once, to prove the runner is replaced."""

    def __init__(self, name: str = "blocking", seconds: int = 20):
        super().__init__()
        self.name = name
        self.seconds = seconds

    def serialize(self):
        return ("trigger_fixtures.BlockingTrigger", {"name": self.name, "seconds": self.seconds})

    async def run(self):
        marker(f"{self.name}-start")
        once = Path(os.environ.get("TRIGGER_FIXTURE_DIR", "/tmp/trigger_fixture")) / "blocked-once"
        if not once.exists():
            once.write_text("1")
            time.sleep(self.seconds)
        yield TriggerEvent({"unblocked": True})


class HealthyTrigger(BaseTrigger):
    """Fires quickly; must not be starved forever by a blocking trigger."""

    def __init__(self, name: str = "healthy"):
        super().__init__()
        self.name = name

    def serialize(self):
        return ("trigger_fixtures.HealthyTrigger", {"name": self.name})

    async def run(self):
        marker(f"{self.name}-start")
        await asyncio.sleep(0.5)
        marker(f"{self.name}-event")
        yield TriggerEvent({"healthy": True})


class NoEventTrigger(BaseTrigger):
    """Ends without yielding: the dependent task must be failed."""

    def serialize(self):
        return ("trigger_fixtures.NoEventTrigger", {})

    async def run(self):
        marker("no-event-run")
        return
        yield TriggerEvent({})  # pragma: no cover

    async def cleanup(self):
        marker("no-event-cleanup")

    async def on_kill(self):
        marker("no-event-on-kill")


class PrintingTrigger(BaseTrigger):
    """Writes to stdout without a newline right before yielding, like a chatty provider."""

    def serialize(self):
        return ("trigger_fixtures.PrintingTrigger", {})

    async def run(self):
        marker("printing-event")
        print("printing noise", end="")
        yield TriggerEvent({"printed": True})


class RetryTrigger(BaseTrigger):
    """Fails the task with xcoms on the first attempt, succeeds on the retried one."""

    def __init__(self, name: str = "retry"):
        super().__init__()
        self.name = name

    def serialize(self):
        return ("trigger_fixtures.RetryTrigger", {"name": self.name})

    async def run(self):
        from airflow.triggers.base import TaskFailedEvent, TaskSuccessEvent

        directory = Path(os.environ.get("TRIGGER_FIXTURE_DIR", "/tmp/trigger_fixture"))
        directory.mkdir(parents=True, exist_ok=True)
        counter = directory / f"{self.name}-attempts"
        attempts = int(counter.read_text()) if counter.exists() else 0
        counter.write_text(str(attempts + 1))
        marker(f"{self.name}-run-{attempts + 1}")
        if attempts == 0:
            yield TaskFailedEvent(xcoms={"retry_xcom": "first"})
        else:
            yield TaskSuccessEvent(xcoms={"retry_xcom": "second"})


class SuccessTrigger(BaseTrigger):
    """Yields a success event, so a task can finish from its trigger."""

    def __init__(self, name: str = "success"):
        super().__init__()
        self.name = name

    def serialize(self):
        return ("trigger_fixtures.SuccessTrigger", {"name": self.name})

    async def run(self):
        from airflow.triggers.base import TaskSuccessEvent

        marker(f"{self.name}-success")
        yield TaskSuccessEvent(xcoms={"success_xcom": "done"})


class CountingTrigger(BaseTrigger):
    """Marks its start: two triggerers must never run the same trigger twice."""

    def __init__(self, name: str = "count", seconds: float = 3.0):
        super().__init__()
        self.name = name
        self.seconds = seconds

    def serialize(self):
        return ("trigger_fixtures.CountingTrigger", {"name": self.name, "seconds": self.seconds})

    async def run(self):
        marker(f"{self.name}-start")
        await asyncio.sleep(self.seconds)
        yield TriggerEvent({"name": self.name})


class GateTrigger(BaseTrigger):
    """Waits for a gate file before yielding, so the harness can rewrite next_kwargs meanwhile."""

    def __init__(self, name: str = "gate"):
        super().__init__()
        self.name = name

    def serialize(self):
        return ("trigger_fixtures.GateTrigger", {"name": self.name})

    async def run(self):
        directory = Path(os.environ.get("TRIGGER_FIXTURE_DIR", "/tmp/trigger_fixture"))
        marker(f"{self.name}-start")
        while not (directory / f"{self.name}-gate").exists():
            await asyncio.sleep(0.2)
        marker(f"{self.name}-event")
        yield TriggerEvent({"gate": True})


class BadImportTrigger(BaseTrigger):
    """Defers onto a module that calls sys.exit() when imported."""

    def serialize(self):
        return ("trigger_bad_import.BadTrigger", {})

    async def run(self):
        marker("bad-import-run")
        yield TriggerEvent({})  # pragma: no cover


class SdkCallsTrigger(BaseTrigger):
    """Uses the SDK from run(), cleanup() and on_kill(), both sync and async."""

    def __init__(self, name: str = "sdk", fail: bool = False):
        super().__init__()
        self.name = name
        self.fail = fail

    def serialize(self):
        return ("trigger_fixtures.SdkCallsTrigger", {"name": self.name, "fail": self.fail})

    async def run(self):
        from airflow.sdk import Variable
        from airflow.sdk.execution_time.context import _async_get_variable, _get_connection

        marker(f"{self.name}-variable-{Variable.get('tr2_var')}")
        marker(f"{self.name}-variable-async-{await _async_get_variable('tr2_var', False)}")
        connection = _get_connection("tr2_conn")
        marker(f"{self.name}-connection-{connection.host}")
        if self.fail:
            raise RuntimeError("sdk trigger failed")
        yield TriggerEvent({"sdk": True})

    async def cleanup(self):
        from airflow.sdk import Variable

        marker(f"{self.name}-cleanup-{Variable.get('tr2_var')}")

    async def on_kill(self):
        from airflow.sdk import Variable

        marker(f"{self.name}-on-kill-{Variable.get('tr2_var')}")


class InitSdkTrigger(BaseTrigger):
    """Calls the SDK from __init__, before the trigger task starts."""

    def __init__(self, name: str = "init-sdk"):
        super().__init__()
        from airflow.sdk import Variable

        self.name = name
        self.value = Variable.get("tr2_var")

    def serialize(self):
        return ("trigger_fixtures.InitSdkTrigger", {"name": self.name})

    async def run(self):
        marker(f"{self.name}-init-{self.value}")
        yield TriggerEvent({"value": self.value})


class ThreadSdkTrigger(BaseTrigger):
    """Calls the SDK from an executor thread, which does not inherit the trigger context."""

    def __init__(self, name: str = "thread-sdk"):
        super().__init__()
        self.name = name

    def serialize(self):
        return ("trigger_fixtures.ThreadSdkTrigger", {"name": self.name})

    async def run(self):
        from airflow.sdk import Variable

        loop = asyncio.get_running_loop()
        value = await loop.run_in_executor(None, Variable.get, "tr2_var")
        marker(f"{self.name}-thread-{value}")
        yield TriggerEvent({"value": value})


class SharedStreamTrigger(BaseEventTrigger):
    """Triggers sharing one key: the poll opens once and fans out to each."""

    def __init__(self, name: str = "shared", behavior: str = "normal", slow: float = 0.0):
        super().__init__()
        self.name = name
        self.behavior = behavior
        self.slow = slow

    def serialize(self):
        return (
            "trigger_fixtures.SharedStreamTrigger",
            {"name": self.name, "behavior": self.behavior, "slow": self.slow},
        )

    def shared_stream_key(self):
        return ("trigger_fixtures.SharedStreamTrigger", "one-source")

    @classmethod
    async def open_shared_stream(cls, kwargs):
        marker(f"shared-stream-open-{kwargs.get('behavior', 'normal')}")
        behavior = kwargs.get("behavior", "normal")
        if behavior == "ends":
            yield 0
            return
        if behavior == "raises":
            yield 0
            raise RuntimeError("the shared stream raised")
        index = 0
        while True:
            yield index
            index += 1
            await asyncio.sleep(0.2)

    async def filter_shared_stream(self, stream):
        if self.slow:
            await asyncio.sleep(self.slow)
        async for value in stream:
            yield TriggerEvent({"shared": value, "name": self.name})
            return


def _ti_state(dag_id, run_id, task_id):
    """What the metadata database already shows: an advance must only see stored events."""
    import psycopg
    from airflow.configuration import conf

    dsn = conf.get("database", "sql_alchemy_conn").replace("postgresql+psycopg", "postgresql")
    with psycopg.connect(dsn) as connection:
        row = connection.execute(
            "select state from task_instance where dag_id = %s and run_id = %s and task_id = %s",
            (dag_id, run_id, task_id),
        ).fetchone()
    return row[0] if row else "none"


class AckProducer(SharedStreamProducer):
    """Ack-mode producer: every advance records what the database already shows."""

    def __init__(self, kwargs):
        self.dag_id = kwargs.get("dag_id", "")
        self.run_id = kwargs.get("run_id", "")
        self.task_id = kwargs.get("task_id", "")

    async def open_stream(self):
        for index in range(3):
            yield index, index
            await asyncio.sleep(0.2)

    async def advance(self, batch):
        for item in batch:
            if item.broker_payload == 2:
                # The event that ends the task: the database must already show it stored.
                marker(
                    f"advance-{item.broker_payload}-"
                    f"{_ti_state(self.dag_id, self.run_id, self.task_id)}"
                )
            else:
                marker(f"advance-{item.broker_payload}")

    async def aclose(self):
        marker("ack-producer-closed")


class AckSharedStreamTrigger(BaseEventTrigger):
    """Ack mode: the broker advance must only cover events already stored."""

    def __init__(self, dag_id: str = "", run_id: str = "", task_id: str = ""):
        super().__init__()
        self.dag_id = dag_id
        self.run_id = run_id
        self.task_id = task_id

    def serialize(self):
        return (
            "trigger_fixtures.AckSharedStreamTrigger",
            {"dag_id": self.dag_id, "run_id": self.run_id, "task_id": self.task_id},
        )

    def shared_stream_key(self):
        return ("trigger_fixtures.AckSharedStreamTrigger", "ack-source")

    @classmethod
    def create_shared_stream_producer(cls, kwargs):
        return AckProducer(kwargs)

    async def filter_shared_stream(self, stream):
        from airflow.triggers.base import TaskSuccessEvent

        async for value in stream:
            marker(f"ack-event-{value}")
            if value == 2:
                yield TaskSuccessEvent()
                return


class TemplatedTrigger(BaseTrigger):
    """Its template field renders from the runtime task context of a start_from_trigger task."""

    def __init__(self, value: str = "unrendered", name: str = "templated"):
        super().__init__()
        self.value = value
        self.name = name

    def serialize(self):
        return ("trigger_fixtures.TemplatedTrigger", {"value": self.value, "name": self.name})

    async def run(self):
        marker(f"{self.name}-rendered-{self.value}")
        yield TriggerEvent({"value": self.value})

    async def cleanup(self):
        marker(f"{self.name}-cleanup")


class TemplatedTrigger(BaseTrigger):
    """A templated field the triggerer renders from the runtime task context."""

    template_fields = ("value",)

    def __init__(self, value: str = ""):
        super().__init__()
        self.value = value

    def serialize(self):
        return ("trigger_fixtures.TemplatedTrigger", {"value": self.value})

    async def run(self):
        marker(f"template-value-{self.value}")
        yield TriggerEvent({"value": self.value})
