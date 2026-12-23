"""Custom triggers for the triggerer harness.

Each trigger appends a line to ``$TRIGGER_FIXTURE_DIR/markers.log`` so the harness can see what
ran in which process, independent of the task state.
"""

from __future__ import annotations

import asyncio
import os
import time
from pathlib import Path

from airflow.triggers.base import BaseTrigger, TriggerEvent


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


class BadImportTrigger(BaseTrigger):
    """Defers onto a module that calls sys.exit() when imported."""

    def serialize(self):
        return ("trigger_bad_import.BadTrigger", {})

    async def run(self):
        marker("bad-import-run")
        yield TriggerEvent({})  # pragma: no cover
