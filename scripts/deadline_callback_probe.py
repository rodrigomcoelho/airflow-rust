"""Probe callback for the native triggerer's deadline path."""
import json
import logging
import os


async def notify(context, **kwargs):
    logging.getLogger(__name__).warning("deadline callback ran")
    with open(os.environ["RUST_DEADLINE_PROBE"], "w", encoding="utf-8") as handle:
        handle.write(json.dumps(context, sort_keys=True, default=str))
    return "probe-ok"
