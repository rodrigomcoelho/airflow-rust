"""Probe sync callback for the native scheduler's executor callback path."""
import json
import os


def notify(context, **kwargs):
    with open(os.environ["RUST_EXECUTOR_PROBE"], "w", encoding="utf-8") as handle:
        handle.write(json.dumps(context, sort_keys=True, default=str))


def _deadline_id(context):
    if context.get("deadline", {}).get("id") != "d":
        raise AssertionError(f"unexpected context: {context!r}")


def kwargs_only(**kwargs):
    if "context" not in kwargs:
        raise AssertionError("context was stripped from a **kwargs callback")
    _deadline_id(kwargs["context"])


class _KeywordFactory:
    def __init__(self, expected):
        self.expected = expected

    def __call__(self, context):
        if context.get("deadline", {}).get("id") != self.expected:
            raise AssertionError(f"unexpected factory context: {context!r}")


def make_keyword_factory(context):
    _deadline_id(context)
    return _KeywordFactory("d")


class _PositionalFactory:
    def __init__(self, expected):
        self.expected = expected

    def __call__(self, *args):
        if len(args) != 1 or args[0].get("deadline", {}).get("id") != self.expected:
            raise AssertionError(f"unexpected positional factory args: {args!r}")


def make_positional_factory(context):
    _deadline_id(context)
    return _PositionalFactory("d")


class _DefaultArgFactory:
    def __call__(self, flag=True):
        if not flag:
            raise AssertionError("factory called with flag disabled")


def make_default_arg_factory(context):
    _deadline_id(context)
    return _DefaultArgFactory()


def raising(context):
    raise ValueError("boom message")
