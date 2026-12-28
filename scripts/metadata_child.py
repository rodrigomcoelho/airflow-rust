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
        "partition_mappers": sorted(plugins_manager.get_partition_mapper_plugins()),
        "import_errors": import_errors,
        "providers": providers,
        "config": {"sections": sections},
        "hook_meta": hook_meta,
        "ui_translations": ui_translations,
        "extra_link_plugins": extra_link_registry(),
        "fab_login": fab_login_settings(),
    }


# Config keys a webserver_config.py may set without taking FAB login off the native path. Any
# other key assigned by the file (RATELIMIT_* storage/keys/limits, SESSION_COOKIE_DOMAIN,
# SESSION_COOKIE_PARTITIONED, custom views/templates, ...) is answered by the reference FAB app.
SAFE_WEBSERVER_CONFIG_KEYS = frozenset(
    {
        "AUTH_TYPE",
        # Imported FAB constants from the stock webserver_config.py template; inert config keys.
        "AUTH_DB",
        "AUTH_LDAP",
        "AUTH_OAUTH",
        "AUTH_REMOTE_USER",
        "SECURITY_MANAGER_CLASS",
        "FAB_SECURITY_MANAGER_CLASS",
        "APP_THEME",
        "AUTH_USER_REGISTRATION",
        "BABEL_DEFAULT_LOCALE",
        "LOGOUT_REDIRECT_URL",
        "WTF_CSRF_ENABLED",
        "WTF_CSRF_CHECK_DEFAULT",
        "WTF_CSRF_TIME_LIMIT",
        "WTF_CSRF_FIELD_NAME",
        "WTF_CSRF_HEADERS",
        "WTF_CSRF_SSL_STRICT",
        "SESSION_PERMANENT",
        "SESSION_REFRESH_EACH_REQUEST",
        "PERMANENT_SESSION_LIFETIME",
        "SESSION_COOKIE_NAME",
        "SESSION_COOKIE_HTTPONLY",
        "SESSION_COOKIE_SECURE",
        "SESSION_COOKIE_SAMESITE",
        "SESSION_COOKIE_PATH",
        "AUTH_RATE_LIMITED",
        "AUTH_RATE_LIMIT",
        "RATELIMIT_ENABLED",
    }
)


def _flask_app_state(app) -> dict:
    """Values webserver_config.py can mutate through ``flask.current_app`` while it is loaded."""

    def hooks(mapping) -> dict:
        return {key: tuple(id(func) for func in funcs) for key, funcs in mapping.items() if funcs}

    return {
        "before_request": hooks(app.before_request_funcs),
        "after_request": hooks(app.after_request_funcs),
        "teardown_request": hooks(app.teardown_request_funcs),
        "url_value_preprocessors": hooks(app.url_value_preprocessors),
        "url_default_functions": hooks(app.url_default_functions),
        "template_context_processors": hooks(
            getattr(app, "template_context_processors", {})
        ),
        "before_first_request": hooks(getattr(app, "before_first_request_funcs", {})),
        "error_handlers": sorted(str(key) for key in app.error_handler_spec),
        "view_functions": sorted(app.view_functions),
        "url_rules": len(list(app.url_map.iter_rules())),
        "blueprints": sorted(app.blueprints),
        "template_folder": app.template_folder,
        "static_folder": app.static_folder,
        "static_url_path": app.static_url_path,
        "jinja_loader": id(app.jinja_env.loader),
        "jinja_filters": {key: id(value) for key, value in app.jinja_env.filters.items()},
        "jinja_tests": {key: id(value) for key, value in app.jinja_env.tests.items()},
        "jinja_globals": {key: id(value) for key, value in app.jinja_env.globals.items()},
        "jinja_policies": dict(app.jinja_env.policies),
        "extensions": sorted(app.extensions),
        "session_interface": id(type(app.session_interface)),
        "wsgi_app": id(type(app.wsgi_app)),
    }


def fab_login_settings() -> dict:
    """FAB login/session/CSRF configuration after webserver_config.py and AppBuilder defaults.

    User code lives in ``webserver_config.py`` (it can switch AUTH_TYPE or install a custom
    security manager/auth view), so the Rust login answers natively only when it is plain
    AUTH_DB and the immutable Flask-AppBuilder defaults are intact. Everything else keeps the
    reference FAB path through the fallback.
    """
    try:
        from datetime import timedelta

        from flask import Flask
        from flask_appbuilder.const import AUTH_DB
        from limits import parse_many

        from airflow.api_fastapi.app import create_auth_manager, get_cookie_path
        from airflow.configuration import conf
        from airflow.providers.fab.auth_manager.fab_auth_manager import FabAuthManager
        from airflow.providers.fab.www.extensions.init_session import (
            get_max_session_lifetime_seconds,
        )
        from airflow.providers.fab.www.utils import get_session_lifetime_config
        from airflow.utils.net import get_hostname

        auth_manager = create_auth_manager()
        if not isinstance(auth_manager, FabAuthManager):
            return {"supported": False, "reason": "auth manager is not FabAuthManager"}

        app = Flask(__name__)
        app.secret_key = conf.get("api", "SECRET_KEY")
        app.config["SQLALCHEMY_DATABASE_URI"] = conf.get("database", "SQL_ALCHEMY_CONN")
        app.config["SQLALCHEMY_TRACK_MODIFICATIONS"] = False
        app.config["PERMANENT_SESSION_LIFETIME"] = timedelta(minutes=get_session_lifetime_config())
        app.config["SESSION_COOKIE_HTTPONLY"] = True
        app.config["SESSION_COOKIE_PATH"] = get_cookie_path()
        if conf.has_option("fab", "COOKIE_SECURE"):
            app.config["SESSION_COOKIE_SECURE"] = conf.getboolean("fab", "COOKIE_SECURE")
        if conf.has_option("fab", "COOKIE_SAMESITE"):
            app.config["SESSION_COOKIE_SAMESITE"] = conf.get("fab", "COOKIE_SAMESITE")
        webserver_config = conf.get_mandatory_value("fab", "config_file")
        from flask.config import Config

        # Load the file exactly once, keeping the keys it assigned (and any hooks/mutators it
        # registers through current_app during execution) for the conservative gate below.
        probe = Config(app.root_path)
        before_state = _flask_app_state(app)
        before_config = dict(app.config)
        with app.app_context():
            probe.from_pyfile(webserver_config, silent=True)
        dynamic_changed = {
            key
            for key, value in app.config.items()
            if key not in before_config or before_config[key] != value
        }
        app.config.update(probe)
        after_state = _flask_app_state(app)
        webserver_keys = set(probe.keys()) | dynamic_changed
        file_mutated_app = before_state != after_state
        auth_role_public = conf.get("fab", "auth_role_public", fallback="") or ""
        if auth_role_public:
            app.config["AUTH_ROLE_PUBLIC"] = auth_role_public

        # AppBuilderSetdefaults run after webserver_config.py.
        auth_rate_limited = conf.getboolean("fab", "AUTH_RATE_LIMITED")
        auth_rate_limit = conf.get("fab", "AUTH_RATE_LIMIT")
        app.config.setdefault("RATELIMIT_ENABLED", auth_rate_limited)
        app.config.setdefault("AUTH_RATE_LIMITED", auth_rate_limited)
        app.config.setdefault("AUTH_RATE_LIMIT", auth_rate_limit)

        auth_type = app.config.get("AUTH_TYPE", AUTH_DB)
        security_manager = app.config.get("SECURITY_MANAGER_CLASS") or app.config.get(
            "FAB_SECURITY_MANAGER_CLASS"
        )
        reasons = []
        if auth_type != AUTH_DB:
            reasons.append(f"AUTH_TYPE={auth_type!r}")
        if security_manager is not None:
            reasons.append("custom security manager")
        if conf.getboolean("fab", "ENABLE_PROXY_FIX", fallback=False):
            reasons.append("[fab] enable_proxy_fix is enabled")
        api_secret = conf.get("api", "SECRET_KEY")
        if app.secret_key != api_secret:
            reasons.append("webserver_config.py changes SECRET_KEY")
        if (
            "WTF_CSRF_SECRET_KEY" in webserver_keys
            and app.config.get("WTF_CSRF_SECRET_KEY") is not None
        ):
            reasons.append("webserver_config.py sets WTF_CSRF_SECRET_KEY")
        unknown_keys = sorted(
            key
            for key in webserver_keys
            if key not in SAFE_WEBSERVER_CONFIG_KEYS
            and key not in {"SECRET_KEY", "WTF_CSRF_SECRET_KEY"}
        )
        if unknown_keys:
            reasons.append(
                "webserver_config.py sets unsupported keys: " + ", ".join(unknown_keys)
            )
        if file_mutated_app:
            reasons.append("webserver_config.py mutates the Flask app or hooks")
        supported = not reasons

        rate_limited = bool(app.config.get("AUTH_RATE_LIMITED", True)) and bool(
            app.config.get("RATELIMIT_ENABLED", True)
        )
        rate_limits = []
        if rate_limited:
            rate_text = app.config.get("AUTH_RATE_LIMIT", auth_rate_limit)
            try:
                rate_limits = [
                    {
                        "amount": int(item.amount),
                        "period_seconds": int(item.get_expiry()),
                        "text": str(item),
                    }
                    for item in parse_many(rate_text)
                ]
            except Exception:
                return {"supported": False, "reason": f"invalid auth_rate_limit: {rate_text!r}"}

        timezone = conf.get("core", "default_timezone")
        if timezone == "system":
            from pendulum import local_timezone

            timezone = local_timezone().name
        elif timezone == "utc":
            timezone = "UTC"

        csrf_time_limit = app.config.get("WTF_CSRF_TIME_LIMIT", 3600)
        if csrf_time_limit is not None:
            csrf_time_limit = int(csrf_time_limit)
        lifetime = app.config["PERMANENT_SESSION_LIFETIME"]
        lifetime_seconds = (
            int(lifetime.total_seconds()) if hasattr(lifetime, "total_seconds") else int(lifetime)
        )
        expose_hostname = conf.getboolean("fab", "EXPOSE_HOSTNAME")
        return {
            "supported": bool(supported),
            "reason": None if supported else "; ".join(reasons),
            "login_url": auth_manager.get_url_login(),
            "logout_url": auth_manager.get_url_logout(),
            "index_redirect": conf.get("api", "base_url", fallback="/") or "/",
            "app_theme": app.config.get("APP_THEME", "") or "",
            "auth_user_registration": bool(app.config.get("AUTH_USER_REGISTRATION", False)),
            "babel_default_locale": app.config.get("BABEL_DEFAULT_LOCALE", "en") or "en",
            "logout_redirect_url": app.config.get("LOGOUT_REDIRECT_URL"),
            "csrf_enabled": bool(app.config.get("WTF_CSRF_ENABLED", True)),
            "csrf_check_default": bool(app.config.get("WTF_CSRF_CHECK_DEFAULT", True)),
            "csrf_time_limit": csrf_time_limit,
            "csrf_field_name": app.config.get("WTF_CSRF_FIELD_NAME", "csrf_token"),
            "csrf_headers": list(
                app.config.get("WTF_CSRF_HEADERS", ["X-CSRFToken", "X-CSRF-Token"])
            ),
            "csrf_ssl_strict": bool(app.config.get("WTF_CSRF_SSL_STRICT", True)),
            "session_backend": conf.get("fab", "SESSION_BACKEND"),
            "session_permanent": bool(app.config.get("SESSION_PERMANENT", True)),
            "session_refresh_each_request": bool(
                app.config.get("SESSION_REFRESH_EACH_REQUEST", True)
            ),
            "session_cookie_name": app.config.get("SESSION_COOKIE_NAME", "session"),
            "session_cookie_httponly": bool(app.config.get("SESSION_COOKIE_HTTPONLY", True)),
            "session_cookie_secure": bool(app.config.get("SESSION_COOKIE_SECURE", False)),
            "session_cookie_samesite": app.config.get("SESSION_COOKIE_SAMESITE"),
            "session_cookie_path": app.config.get("SESSION_COOKIE_PATH") or get_cookie_path(),
            "session_lifetime_seconds": lifetime_seconds,
            "session_max_lifetime_seconds": int(get_max_session_lifetime_seconds()),
            "rate_limited": rate_limited,
            "rate_limits": rate_limits,
            "navbar_color": conf.get("fab", "NAVBAR_COLOR") or "#fff",
            "server_timezone": timezone,
            "hostname": get_hostname() if expose_hostname else "redact",
            "api_ssl_cert": bool(conf.get("api", "ssl_cert", fallback="")),
            # For the FAB users/roles API. Werkzeug 3 makes scrypt the default hash, and the
            # registration role defaults to the public role the file and `[fab]` set, if any.
            "auth_role_public": app.config.get("AUTH_ROLE_PUBLIC"),
            "auth_user_registration_role": app.config.get(
                "AUTH_USER_REGISTRATION_ROLE", app.config.get("AUTH_ROLE_PUBLIC")
            ),
            "password_hash_method": app.config.get("FAB_PASSWORD_HASH_METHOD", "scrypt"),
        }
    except Exception as error:
        return {"supported": False, "reason": f"{type(error).__name__}: {error}"}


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
    if mode == "bundle_url":
        from airflow.models.dagbundle import DagBundleModel

        bundle = DagBundleModel(name=request["name"])
        bundle.signed_url_template = request["signed_url_template"]
        bundle.template_params = request["template_params"]
        return json.dumps({"url": bundle.render_url(request["version"])})
    raise ValueError(f"unknown metadata mode: {mode!r}")


if __name__ == "__main__":
    print(main())
