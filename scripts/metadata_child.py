"""Plugins/providers metadata for the native API (ADR-100).

The lists are Python-defined (`plugins_manager`, `ProvidersManager`), so the API asks this child,
which mirrors `routes/public/{plugins,providers}.py` and prints the response body.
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
