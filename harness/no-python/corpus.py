"""Runs inside the reference container: every HTTP operation and CLI command of 3.4.1."""

import argparse
import pathlib

import airflow.api_fastapi
import airflow.providers.fab
import yaml
from airflow.cli.cli_parser import get_parser

SPECS = [
    (airflow.api_fastapi, "core_api/openapi/v2-rest-api-generated.yaml", ""),
    (airflow.api_fastapi, "core_api/openapi/_private_ui.yaml", ""),
    (airflow.providers.fab, "auth_manager/api_fastapi/openapi/v2-fab-auth-manager-generated.yaml", "/auth"),
]
for package, spec, prefix in SPECS:
    document = yaml.safe_load((pathlib.Path(package.__path__[0]) / spec).read_text())
    for path, operations in document["paths"].items():
        for method in operations:
            print("http", method.upper(), prefix + path)


def walk(parser, words):
    groups = [a for a in parser._actions if isinstance(a, argparse._SubParsersAction)]
    if not groups:
        print("cli", *words)
    for group in groups:
        for name, child in group.choices.items():
            walk(child, [*words, name])


walk(get_parser(), [])
