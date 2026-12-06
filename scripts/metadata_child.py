"""Plugins/providers/config metadata for the native API (ADR-100).

The lists are Python-defined (`plugins_manager`, `ProvidersManager`, `conf.as_dict`), so the API
asks this child, which mirrors `routes/public/{plugins,providers,config}.py` and prints the
response body.
"""
import json
import sys


def main() -> str:
    request = json.load(sys.stdin)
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
        valid = []
        for plugin_dict in plugins_info:
            try:
                valid.append(PluginResponse.model_validate(plugin_dict))
            except Exception:  # noqa: BLE001 - the route skips a plugin it cannot validate
                continue
        page = valid[offset_value : offset_value + limit_value]
        return PluginCollectionResponse(plugins=page, total_entries=len(valid)).model_dump_json()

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
