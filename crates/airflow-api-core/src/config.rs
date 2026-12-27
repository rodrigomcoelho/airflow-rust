//! `GET /api/v2/config` for deployments that set `[api] expose_config`.
//!
//! Sources: `airflow-core/src/airflow/api_fastapi/core_api/routes/public/config.py:91-145`,
//! `core_api/services/public/config.py:26-90` and
//! `shared/configuration/src/airflow_shared/configuration/parser.py:1809-1917`.
//!
//! The reference builds the body from `conf.as_dict(display_source=False,
//! display_sensitive=False)`: every registered section and option in configuration-description
//! order, with sensitive values replaced by `< hidden >`. This native builder uses the checked-in
//! option inventory (`airflow-config`'s `config list` output, which has the same order) and the
//! value lookup (`env → airflow.cfg → defaults`). Provider-contributed options are in the
//! inventory, but their defaults come from the installed provider packages; they resolve to an
//! empty string here. Deployments that need the exact Python body use the metadata child.

use std::sync::OnceLock;

use airflow_ui_api::dto::admin::{Config, ConfigOption, ConfigSection};

/// The `[api] expose_config` switch (`_check_expose_config`).
pub fn expose_config() -> bool {
    match airflow_config::get("api", "expose_config")
        .as_deref()
        .map(str::trim)
    {
        // Deprecated spelling accepted by the reference until it is removed.
        Some(value) if value.eq_ignore_ascii_case("non-sensitive-only") => true,
        Some(value) => truthy(value),
        None => false,
    }
}

/// `conf.getboolean`: the spellings the Python parser accepts.
fn truthy(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "true" | "t" | "yes" | "y" | "on" | "1"
    )
}

/// The `Config` response: sections and options in `config list` order, sensitive values masked.
///
/// Callers must check [`expose_config`] first; the reference answers 403 otherwise.
pub fn config() -> Config {
    Config {
        sections: inventory()
            .iter()
            .map(|(section, keys)| ConfigSection {
                name: section.clone(),
                options: keys
                    .iter()
                    .map(|key| ConfigOption {
                        key: key.clone(),
                        value: option_value(section, key),
                    })
                    .collect(),
            })
            .collect(),
    }
}

fn option_value(section: &str, key: &str) -> String {
    let value = airflow_config::get(section, key).unwrap_or_default();
    if !value.is_empty() && sensitive(section, key) {
        return "< hidden >".to_string();
    }
    value
}

/// Options the 3.4.0 configuration description marks `sensitive: true`
/// (`airflow-core/src/airflow/config_templates/config.yml`), plus the synthetic per-key
/// secrets-backend overrides the reference masks separately
/// (`services/public/config.py:26-66`).
fn sensitive(section: &str, key: &str) -> bool {
    let marked = matches!(
        (section, key),
        ("core", "fernet_key")
            | ("core", "asset_manager_kwargs")
            | ("database", "sql_alchemy_conn")
            | ("database", "sql_alchemy_conn_async")
            | ("database", "sql_alchemy_engine_args")
            | ("logging", "remote_task_handler_kwargs")
            | ("secrets", "backend_kwargs")
            | ("api", "secret_key")
            | ("workers", "secrets_backend_kwargs")
            | ("api_auth", "jwt_secret")
            | ("sentry", "sentry_dsn")
            // `sensitive: true` in the provider descriptions (`provider.yaml`).
            | ("celery", "broker_url")
            | ("celery", "result_backend")
            | ("celery", "flower_basic_auth")
            | ("celery_broker_transport_options", "sentinel_kwargs")
            | ("celery_result_backend_transport_options", "sentinel_kwargs")
            | ("opensearch", "username")
    );
    let per_key = matches!(
        (section, key),
        ("secrets", _) if key.starts_with("backend_kwarg__")
    ) || matches!(
        (section, key),
        ("workers", _) if key.starts_with("secrets_backend_kwarg__")
    );
    // Provider descriptions are marked sensitive by this suffix heuristic when the description
    // does not say so itself (`parser.py:379-380`); over-masking in the native fallback is safer
    // than leaking a provider option.
    // shortcut: the provider list above is fixed; generate it with `options.txt` if providers change.
    marked || per_key || key.ends_with("password") || key.ends_with("secret")
}

/// `config list` sections and option names, parsed once from the checked-in inventory.
fn inventory() -> &'static [(String, Vec<String>)] {
    static PARSED: OnceLock<Vec<(String, Vec<String>)>> = OnceLock::new();
    PARSED.get_or_init(|| {
        let mut sections: Vec<(String, Vec<String>)> = Vec::new();
        for line in airflow_config::list_output().lines() {
            if let Some(name) = line
                .strip_prefix('[')
                .and_then(|line| line.strip_suffix(']'))
            {
                sections.push((name.to_string(), Vec::new()));
                continue;
            }
            let Some(option) = line.strip_prefix("# ") else {
                continue;
            };
            let key = option.split_once(" = ").map_or(option, |(key, _)| key);
            if let Some((_, keys)) = sections.last_mut() {
                keys.push(key.trim().to_string());
            }
        }
        sections
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_inventory_keeps_config_list_order() {
        let inventory = inventory();
        assert_eq!(inventory.len(), 50);
        assert_eq!(inventory[0].0, "core");
        assert_eq!(inventory[0].1[0], "dags_folder");
        assert!(inventory.iter().any(|(name, _)| name == "api"));
        let api = inventory.iter().find(|(name, _)| name == "api").unwrap();
        assert!(api.1.iter().any(|key| key == "expose_config"));
    }

    #[test]
    fn every_option_has_a_value_and_sensitive_ones_are_masked() {
        let config = config();
        let core = config
            .sections
            .iter()
            .find(|section| section.name == "core")
            .expect("core section");
        assert!(core.options.iter().all(|option| !option.key.is_empty()));
        assert!(
            core.options
                .iter()
                .any(|option| option.key == "dags_folder" && !option.value.is_empty())
        );
        let database = config
            .sections
            .iter()
            .find(|section| section.name == "database")
            .expect("database section");
        let sql_alchemy = database
            .options
            .iter()
            .find(|option| option.key == "sql_alchemy_conn")
            .expect("sql_alchemy_conn");
        assert_eq!(sql_alchemy.value, "< hidden >");
    }

    #[test]
    fn masking_covers_the_reference_sensitive_set() {
        assert!(sensitive("core", "fernet_key"));
        assert!(sensitive("api_auth", "jwt_secret"));
        assert!(sensitive("secrets", "backend_kwarg__vault__role_id"));
        assert!(sensitive("workers", "secrets_backend_kwarg__x"));
        assert!(sensitive("smtp", "smtp_password"));
        assert!(!sensitive("core", "dags_folder"));
        assert!(!sensitive("api", "expose_config"));
    }

    #[test]
    fn masking_covers_provider_sensitive_options() {
        for (section, key) in [
            ("celery", "broker_url"),
            ("celery", "result_backend"),
            ("celery", "flower_basic_auth"),
            ("celery_broker_transport_options", "sentinel_kwargs"),
            ("celery_result_backend_transport_options", "sentinel_kwargs"),
            ("opensearch", "username"),
        ] {
            assert!(sensitive(section, key), "[{section}] {key}");
        }
    }

    #[test]
    fn the_switch_accepts_the_reference_boolean_spellings() {
        assert!(truthy("True"));
        assert!(truthy("1"));
        assert!(truthy("on"));
        assert!(!truthy("False"));
        assert!(!truthy(""));
    }
}
