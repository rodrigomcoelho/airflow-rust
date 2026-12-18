"""Plugins/providers/config and connections metadata for the native API (ADR-100).

The lists are Python-defined (`plugins_manager`, `ProvidersManager`, `conf.as_dict`, provider
hooks), so the API asks this child, which mirrors `routes/public/{plugins,providers,config}.py`,
`routes/ui/connections.py` and `routes/public/connections.py` and prints the response body.
"""
import json
import os
import sys


def connection_test(body: dict) -> dict:
    """Mirror `test_connection` in `routes/public/connections.py`."""
    from airflow.configuration import conf

    if conf.get("core", "test_connection", fallback="Disabled").lower().strip() != "enabled":
        return {
            "error": {
                "status": 403,
                "message": "Testing connections is disabled in Airflow configuration. "
                "Contact your deployment admin to enable it.",
            }
        }

    from airflow.api_fastapi.core_api.datamodels.connections import ConnectionBody
    from airflow.api_fastapi.core_api.services.public.connections import update_orm_from_pydantic
    from airflow.exceptions import AirflowNotFoundException
    from airflow.models import Connection
    from airflow.secrets.environment_variables import CONN_ENV_PREFIX
    from airflow.utils.strings import get_random_string

    mask = "***"

    def normalized(value):
        return None if value in (None, "", 0) else value

    try:
        test_body = ConnectionBody.model_validate(body)
    except Exception as error:  # noqa: BLE001 - surface the same validation message to the UI
        return {"error": {"status": 422, "message": str(error)}}

    transient_conn_id = get_random_string()
    conn_env_var = f"{CONN_ENV_PREFIX}{transient_conn_id.upper()}"
    try:
        try:
            existing = Connection.get_connection_from_secrets(test_body.connection_id)
        except AirflowNotFoundException:
            existing = None
        if existing is not None:
            fields_set = test_body.model_fields_set
            host_changed = "host" in fields_set and normalized(test_body.host) != normalized(
                existing.host
            )
            port_changed = "port" in fields_set and normalized(test_body.port) != normalized(
                existing.port
            )
            supplies_password = (
                "password" in fields_set and bool(test_body.password) and test_body.password != mask
            )
            if (host_changed or port_changed) and not supplies_password:
                return {
                    "error": {
                        "status": 400,
                        "message": "The host or port to test differs from the stored connection. "
                        "Include the credentials to test in the request body.",
                    }
                }

        if existing is not None:
            existing.conn_id = transient_conn_id
            update_orm_from_pydantic(existing, test_body)
            conn = existing
        else:
            data = test_body.model_dump(by_alias=True)
            data["conn_id"] = transient_conn_id
            conn = Connection(**data)

        os.environ[conn_env_var] = conn.get_uri()
        status, message = conn.test_connection()
        return {"status": status, "message": message}
    finally:
        os.environ.pop(conn_env_var, None)


def main() -> str:
    request = json.load(sys.stdin)

    if request["mode"] == "hook_meta":
        from airflow.api_fastapi.core_api.services.ui.connections import HookMetaService

        return json.dumps([meta.model_dump(mode="json") for meta in HookMetaService.hook_meta_data()])

    if request["mode"] == "connection_test":
        return json.dumps(connection_test(request.get("body") or {}))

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
