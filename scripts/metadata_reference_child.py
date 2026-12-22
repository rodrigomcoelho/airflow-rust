"""Plugins/providers/config and connections metadata for the native API (ADR-100).

The lists are Python-defined (`plugins_manager`, `ProvidersManager`, `conf.as_dict`, provider
hooks), so the API asks this child, which mirrors `routes/public/{plugins,providers,config}.py`,
`routes/ui/connections.py` and `routes/public/connections.py` and prints the response body.
"""
import json
import os
import sys


def connection_test(body, execute: bool = False) -> dict:
    """Mirror `test_connection` in `routes/public/connections.py` (3.4.1)."""
    from fastapi.encoders import jsonable_encoder
    from pydantic import ValidationError

    from airflow.api_fastapi.core_api.datamodels.connections import ConnectionTestBody
    from airflow.configuration import conf
    from airflow.exceptions import AirflowNotFoundException
    from airflow.models import Connection
    from airflow.secrets.environment_variables import CONN_ENV_PREFIX
    from airflow.utils.strings import get_random_string

    try:
        test_body = ConnectionTestBody.model_validate(body)
    except ValidationError as error:
        errors = []
        for item in error.errors(include_url=False):
            item = dict(item)
            item["loc"] = ["body", *item.get("loc", ())]
            errors.append(item)
        return {
            "error": {
                "status": 422,
                "message": str(error),
                "body": {"detail": jsonable_encoder(errors)},
            }
        }

    if conf.get("core", "test_connection", fallback="Disabled").lower().strip() != "enabled":
        return {
            "error": {
                "status": 403,
                "message": "Testing connections is disabled in Airflow configuration. "
                "Contact your deployment admin to enable it.",
            }
        }

    if test_body.is_stored_connection() and not execute:
        return {
            "stored": {
                "connection_id": test_body.connection_id,
                "team_name": test_body.team_name,
            }
        }

    transient_conn_id = get_random_string()
    conn_env_var = f"{CONN_ENV_PREFIX}{transient_conn_id.upper()}"
    try:
        if test_body.is_stored_connection():
            team_name = Connection.get_team_name(test_body.connection_id) or test_body.team_name
            try:
                conn = Connection.get_connection_from_secrets(
                    test_body.connection_id, team_name=team_name
                )
            except AirflowNotFoundException:
                return {
                    "error": {
                        "status": 404,
                        "message": f"The Connection with connection_id: `{test_body.connection_id}` was not found",
                    }
                }
        else:
            conn = Connection(**test_body.model_dump(by_alias=True))
        conn.conn_id = transient_conn_id

        os.environ[conn_env_var] = conn.get_uri()
        status, message = conn.test_connection()
        return {"status": status, "message": message}
    finally:
        os.environ.pop(conn_env_var, None)


def extra_link_registry() -> dict:
    from airflow import plugins_manager

    teams_by_class = plugins_manager._get_extra_link_class_teams()

    def encode(link, *, with_operators: bool) -> dict:
        teams = teams_by_class.get(type(link))
        operators = link.operators if with_operators else ()
        return {
            "name": link.name,
            "teams": None if teams is None else list(teams),
            "operators": [
                [operator.__module__, operator.__name__] for operator in operators
            ],
        }

    return {
        "global": [
            encode(link, with_operators=False)
            for link in plugins_manager.get_global_operator_extra_links()
        ],
        "operator": [
            encode(link, with_operators=True)
            for link in plugins_manager.get_operator_extra_links()
        ],
    }


def main() -> str:
    request = json.load(sys.stdin)

    if request["mode"] == "extra_link_plugins":
        return json.dumps(extra_link_registry())

    if request["mode"] == "hook_meta":
        from airflow.api_fastapi.core_api.services.ui.connections import HookMetaService

        return json.dumps([meta.model_dump(mode="json") for meta in HookMetaService.hook_meta_data()])

    if request["mode"] == "connection_test":
        return json.dumps(
            connection_test(request.get("body"), request.get("execute", False))
        )

    if request["mode"] == "ui_translations":
        from airflow import plugins_manager

        return json.dumps(plugins_manager.get_ui_translations())

    from airflow.configuration import conf

    fallback = conf.getint("api", "fallback_page_limit")
    maximum = conf.getint("api", "maximum_page_limit")
    limit = request.get("limit")
    offset = request.get("offset")
    limit_value = min(limit if limit is not None else fallback, maximum)
    offset_value = offset or 0

    if request["mode"] == "config":
        from airflow.api_fastapi.core_api.datamodels.config import Config, ConfigOption, ConfigSection
        from airflow.api_fastapi.core_api.services.public.config import (
            _check_expose_config,
            _mask_per_key_sensitive_options,
        )

        display_sensitive = _check_expose_config()
        conf_dict = conf.as_dict(display_source=False, display_sensitive=display_sensitive)
        if not display_sensitive:
            _mask_per_key_sensitive_options(conf_dict)
        return Config(
            sections=[
                ConfigSection(
                    name=section,
                    options=[ConfigOption(key=key, value=value) for key, value in options.items()],
                )
                for section, options in conf_dict.items()
            ]
        ).model_dump_json()

    if request["mode"] == "plugin_import_errors":
        from airflow import plugins_manager
        from airflow.api_fastapi.core_api.datamodels.plugins import (
            PluginImportErrorCollectionResponse,
        )

        import_errors = plugins_manager.get_import_errors()
        return PluginImportErrorCollectionResponse.model_validate(
            {
                "import_errors": [
                    {"source": source, "error": error} for source, error in import_errors.items()
                ],
                "total_entries": len(import_errors),
            }
        ).model_dump_json()

    if request["mode"] == "plugins":
        from airflow import plugins_manager
        from airflow.api_fastapi.core_api.datamodels.plugins import (
            PluginCollectionResponse,
            PluginResponse,
        )

        plugins_info = sorted(plugins_manager.get_plugin_info(), key=lambda item: item["name"])
        teams = request.get("teams")
        if teams is not None:
            plugins_info = [
                plugin
                for plugin in plugins_info
                if plugin.get("team_name") is None or plugin["team_name"] in teams
            ]
        valid = []
        for plugin_dict in plugins_info:
            try:
                valid.append(PluginResponse.model_validate(plugin_dict))
            except Exception:  # noqa: BLE001 - the route skips a plugin it cannot validate
                continue
        page = valid[offset_value : offset_value + limit_value]
        return PluginCollectionResponse(plugins=page, total_entries=len(valid)).model_dump_json()

    if request["mode"] == "plugins/importErrors":
        from airflow import plugins_manager
        from airflow.api_fastapi.core_api.datamodels.plugins import (
            PluginImportErrorCollectionResponse,
        )

        import_errors = plugins_manager.get_import_errors()
        return PluginImportErrorCollectionResponse.model_validate(
            {
                "import_errors": [
                    {"source": source, "error": error}
                    for source, error in import_errors.items()
                ],
                "total_entries": len(import_errors),
            }
        ).model_dump_json()

    from airflow.api_fastapi.core_api.datamodels.providers import ProviderCollectionResponse
    from airflow.api_fastapi.core_api.services.public.providers import _provider_mapper
    from airflow.providers_manager import ProvidersManager

    providers = sorted(
        [_provider_mapper(provider) for provider in ProvidersManager().providers.values()],
        key=lambda provider: provider.package_name,
    )
    total = len(providers)
    providers = providers[offset_value : offset_value + limit_value]
    return ProviderCollectionResponse(providers=providers, total_entries=total).model_dump_json()


if __name__ == "__main__":
    print(main())
