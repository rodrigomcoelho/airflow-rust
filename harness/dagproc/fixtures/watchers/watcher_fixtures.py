"""Triggers used by the asset watcher A/B harness (`harness/dagproc/watchers.sh`)."""

import asyncio

from airflow.triggers.base import BaseEventTrigger, TriggerEvent


class TwoEventTrigger(BaseEventTrigger):
    """Yields two events, then stays alive: a watcher is restarted once it ends."""

    def __init__(self, marker="", queue=None):
        super().__init__(queue=queue)
        self.marker = marker

    def serialize(self):
        return ("watcher_fixtures.TwoEventTrigger", {"marker": self.marker})

    async def run(self):
        # What the state store accessors read and write in run() travels in the event payload,
        # so the A/B proves the SDK request bridge works for a watcher on both stacks.
        state = None
        written = None
        if self.asset_state_store is not None:
            try:
                state = await self.asset_state_store.aget("watcher_probe")
                await self.asset_state_store.aset("watcher_probe", "written")
                written = await self.asset_state_store.aget("watcher_probe")
            except Exception as error:  # the A/B shows the error name if the route fails
                state = f"error: {type(error).__name__}"
        for index in range(2):
            yield TriggerEvent(
                {"index": index, "marker": self.marker, "state": state, "written": written}
            )
            await asyncio.sleep(0.2)
        await asyncio.sleep(3600)


class IdleTrigger(BaseEventTrigger):
    """Never yields: keeps a watcher row busy without producing events."""

    def __init__(self, marker="", delay=None, queue=None):
        super().__init__(queue=queue)
        self.marker = marker
        self.delay = delay

    def serialize(self):
        kwargs = {"marker": self.marker}
        if self.delay is not None:
            # A non-string kwarg: the A/B checks the serialized form round-trips.
            kwargs["delay"] = self.delay
        return ("watcher_fixtures.IdleTrigger", kwargs)

    async def run(self):
        await asyncio.sleep(3600)
