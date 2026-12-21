"""One deferred trigger for the native triggerer.

Reads `{"id", "classpath", "kwargs"}` on stdin, where the parent already decrypted the stored
trigger kwargs (legacy plaintext or Fernet token) into a JSON object, decodes the serde or legacy
BaseSerialization kwargs envelope, runs the async generator of the user's trigger and writes one
JSON line per event:

    {"event": <payload serialized with the SDK serde>}
    {"task_end": "success"}          # a BaseTaskEndEvent ends the task without a worker resume
    {"error": "<traceback>"}         # the trigger raised
    {"done": true}                   # the generator ended without an event
"""

import asyncio
import json
import sys
import traceback


def main() -> None:
    command = json.loads(sys.stdin.readline())
    from airflow.sdk.serde import deserialize, serialize
    from airflow.triggers.base import BaseTaskEndEvent
    from airflow._shared.module_loading import import_string

    try:
        kwargs = deserialize(command["kwargs"])
    except (ImportError, KeyError, AttributeError, TypeError):
        from airflow.serialization.serialized_objects import BaseSerialization

        kwargs = BaseSerialization.deserialize(command["kwargs"])
    trigger = import_string(command["classpath"])(**kwargs)

    async def run() -> None:
        async for event in trigger.run():
            if isinstance(event, BaseTaskEndEvent):
                print(json.dumps({"task_end": event.task_instance_state.value}), flush=True)
            else:
                print(json.dumps({"event": serialize(event.payload)}), flush=True)

    try:
        asyncio.run(run())
        print(json.dumps({"done": True}), flush=True)
    except Exception:
        print(json.dumps({"error": traceback.format_exc()}), flush=True)


if __name__ == "__main__":
    main()
