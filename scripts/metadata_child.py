"""Bounded metadata snapshot and provider-hook child for the native API (ADR-100).

`{"mode": "snapshot"}` runs once at API-server startup and returns every Python-defined
metadata list/config value so Rust shapes, masks and caches it:

- `plugins` / `import_errors`: `plugins_manager.get_plugin_info()` raw plugin dicts and
  `plugins_manager.get_import_errors()`;
- `providers`: package-name/description/version/documentation-url from `ProvidersManager()`;
- `config`: raw `conf.as_dict(display_source=False, display_sensitive=True)` values plus
  `conf.is_sensitive_option` flags, so Rust assembles and masks the Config response;
- `hook_meta`: `HookMetaService.hook_meta_data()`, the provider hook metadata boundary;
- `ui_translations`: `plugins_manager.get_ui_translations()`, the plugin locale contributions
  merged over the embedded bundles by the native i18n routes;
- `extra_link_plugins`: the plugin extra-link registry (link names, matching operator classes
  and class team sets) consumed by the native extra-links route.

`{"mode": "connection_test", ...}` runs only the provider hook: the stored secret lookup
(`Connection.get_connection_from_secrets`) and `Connection.test_connection()`; validation,
the config gate and the stored-vs-transient decision live in Rust.
"""
import json
import os
import sys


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


def snapshot() -> dict:
    from airflow import plugins_manager
    from airflow.api_fastapi.core_api.services.ui.connections import HookMetaService
    from airflow.configuration import conf
    from airflow.providers_manager import ProvidersManager

    plugin_info = plugins_manager.get_plugin_info()
    import_errors = plugins_manager.get_import_errors()
    providers = [
        {
            "package_name": provider.data["package-name"],
            "description": provider.data["description"],
            "version": provider.version,
            "documentation_url": provider.data["documentation-url"],
        }
        for provider in ProvidersManager().providers.values()
    ]
    raw_config = conf.as_dict(display_source=False, display_sensitive=True)
    sections = []
    for section, options in raw_config.items():
        entries = []
        for key, value in options.items():
            if isinstance(value, (tuple, list)):
                value = value[0]
            entries.append(
                {
                    "key": key,
                    "value": value if isinstance(value, str) else str(value),
                    "sensitive": bool(conf.is_sensitive_option(section, key)),
                }
            )
        sections.append({"name": section, "options": entries})
    hook_meta = [meta.model_dump(mode="json") for meta in HookMetaService.hook_meta_data()]
    ui_translations = plugins_manager.get_ui_translations()
    return {
        "plugins": plugin_info,
        "import_errors": import_errors,
        "providers": providers,
        "config": {"sections": sections},
        "hook_meta": hook_meta,
        "ui_translations": ui_translations,
        "extra_link_plugins": extra_link_registry(),
    }


def connection_test(request: dict) -> dict:
    from airflow.exceptions import AirflowNotFoundException
    from airflow.models import Connection
    from airflow.secrets.environment_variables import CONN_ENV_PREFIX

    transient_conn_id = request["transient_conn_id"]
    if "stored" in request:
        stored = request["stored"]
        try:
            conn = Connection.get_connection_from_secrets(
                stored["connection_id"], team_name=stored.get("team_name")
            )
        except AirflowNotFoundException:
            return {"found": False}
    else:
        conn = Connection(**request["transient"])
    conn.conn_id = transient_conn_id
    conn_env_var = f"{CONN_ENV_PREFIX}{transient_conn_id.upper()}"
    try:
        os.environ[conn_env_var] = conn.get_uri()
        status, message = conn.test_connection()
        return {"found": True, "status": status, "message": message}
    finally:
        os.environ.pop(conn_env_var, None)


def main() -> str:
    request = json.load(sys.stdin)
    mode = request["mode"]
    if mode == "snapshot":
        return json.dumps(snapshot(), default=str, separators=(",", ":"), ensure_ascii=False)
    if mode == "extra_link_plugins":
        return json.dumps(extra_link_registry(), separators=(",", ":"), ensure_ascii=False)
    if mode == "connection_test":
        return json.dumps(
            connection_test(request), default=str, separators=(",", ":"), ensure_ascii=False
        )
    raise ValueError(f"unknown metadata mode: {mode!r}")


if __name__ == "__main__":
    print(main())
