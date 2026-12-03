"""Probe sync callback for the native scheduler's executor callback path."""
import json
import os


def notify(context, **kwargs):
    with open(os.environ["RUST_EXECUTOR_PROBE"], "w", encoding="utf-8") as handle:
        handle.write(json.dumps(context, sort_keys=True, default=str))
