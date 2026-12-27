"""Runs inside the reference container: every HTTP operation and CLI command of 3.4.1."""

import argparse
import pathlib

import airflow.api_fastapi
import airflow.providers.fab
import yaml
from airflow.cli.cli_parser import get_parser

SPECS = [
    (airflow.api_fastapi, "core_api/openapi/v2-rest-api-generated.yaml"),
    (airflow.api_fastapi, "core_api/openapi/_private_ui.yaml"),
    (airflow.providers.fab, "auth_manager/api_fastapi/openapi/v2-fab-auth-manager-generated.yaml"),
]
for package, spec in SPECS:
    document = yaml.safe_load((pathlib.Path(package.__path__[0]) / spec).read_text())
    for path, operations in document["paths"].items():
        for method in operations:
            print("http", method.upper(), path)


def placeholder(action):
    """The smallest value argparse accepts for a required argument."""
    if action.choices:
        return str(next(iter(action.choices)))
    return "/tmp/no-python-arg" if "file" in action.dest else "1"


def walk(parser, words):
    groups = [a for a in parser._actions if isinstance(a, argparse._SubParsersAction)]
    if not groups:
        extra = []
        for action in parser._actions:
            if not action.option_strings:
                if action.nargs not in ("?", "*", argparse.REMAINDER):
                    extra.append(placeholder(action))
            elif action.required:
                extra += [action.option_strings[-1], placeholder(action)]
        # Command words and arguments are separated by a tab.
        print("cli " + " ".join(words) + "\t" + " ".join(extra))
    for group in groups:
        for name, child in group.choices.items():
            walk(child, [*words, name])


walk(get_parser(), [])
