//! Configuration of Airflow 3.4.0: lookup order and the `config list` output.
//!
//! Sources: `shared/configuration/src/airflow_shared/configuration/parser.py:304-324` (env → cfg
//! → key_cmd → secrets → defaults), `parser.py:1189-1304` (each step),
//! `airflow-core/src/airflow/__main__.py:54-60` (`config list` also writes the cfg when missing).
//!
//! `key_cmd`, secrets backends and `%` interpolation are not ported yet: the reference stack
//! configures none of them, and no recorded case reaches them.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::OnceLock;

use chrono::Utc;

const OPTIONS: &str = include_str!("../assets/options.txt");
const DEFAULTS: &str = include_str!("../assets/defaults.json");

/// Written to stderr by `airflow config list`; stdout carries the options with hidden values.
pub const LIST_STDERR_HINT: &str = "Values are hidden by default. Use `--show-values` to display them (may include sensitive data).";

/// stdout of `airflow config list` with values hidden, byte for byte.
pub fn list_output() -> &'static str {
    OPTIONS
}

pub fn airflow_home() -> String {
    std::env::var("AIRFLOW_HOME").unwrap_or_else(|_| {
        let home = std::env::var("HOME").unwrap_or_default();
        format!("{home}/airflow")
    })
}

pub fn config_file() -> Option<PathBuf> {
    if let Ok(path) = std::env::var("AIRFLOW_CONFIG") {
        return Some(PathBuf::from(path));
    }
    let candidate = PathBuf::from(airflow_home()).join("airflow.cfg");
    candidate.is_file().then_some(candidate)
}

fn defaults() -> &'static serde_json::Value {
    static PARSED: OnceLock<serde_json::Value> = OnceLock::new();
    PARSED.get_or_init(|| serde_json::from_str(DEFAULTS).unwrap_or(serde_json::Value::Null))
}

fn cfg_values() -> &'static HashMap<(String, String), String> {
    static VALUES: OnceLock<HashMap<(String, String), String>> = OnceLock::new();
    VALUES.get_or_init(|| {
        let Some(path) = config_file() else {
            return HashMap::new();
        };
        let Ok(text) = std::fs::read_to_string(path) else {
            return HashMap::new();
        };
        parse_ini(&text)
    })
}

fn parse_ini(text: &str) -> HashMap<(String, String), String> {
    let mut values = HashMap::new();
    let mut section = String::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if let Some(name) = line.strip_prefix('[').and_then(|l| l.strip_suffix(']')) {
            section = name.to_string();
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        values.insert(
            (section.clone(), key.trim().to_string()),
            value.trim().to_string(),
        );
    }
    values
}

fn env_name(section: &str, key: &str) -> String {
    format!(
        "AIRFLOW__{}__{}",
        section.to_uppercase(),
        key.to_uppercase()
    )
}

fn expand_with(value: &str, home: &str) -> String {
    value.replace("{AIRFLOW_HOME}", home)
}

fn expand(value: &str) -> String {
    expand_with(value, &airflow_home())
}

/// Value of `[section] key`, or `None` when the option is unknown.
///
/// Order: env → `airflow.cfg` → defaults. `key_cmd` and secrets backends come after the file and
/// are not implemented (nothing in the reference stack configures them).
pub fn get(section: &str, key: &str) -> Option<String> {
    let section = section.to_lowercase();
    let key = key.to_lowercase();
    let section = section.as_str();
    let key = key.as_str();
    if let Ok(value) = std::env::var(env_name(section, key)) {
        return Some(value);
    }
    if let Some(value) = cfg_values().get(&(section.to_string(), key.to_string())) {
        return Some(expand(value));
    }
    let option = defaults().get(section)?.get(key)?;
    match option.get("default") {
        Some(serde_json::Value::String(text)) => Some(expand(text)),
        Some(serde_json::Value::Null) | None => Some(String::new()),
        Some(other) => Some(other.to_string()),
    }
}

/// `conf.getboolean` (`airflow_shared/configuration/parser.py`): `t`/`true`/`1` and
/// `f`/`false`/`0`, in any case and with an inline `#` comment. Any other value is `None`; the
/// reference raises for it.
pub fn parse_bool(value: &str) -> Option<bool> {
    let value = value.split('#').next().unwrap_or_default();
    match value.trim().to_lowercase().as_str() {
        "t" | "true" | "1" => Some(true),
        "f" | "false" | "0" => Some(false),
        _ => None,
    }
}

/// `[core] multi_team`. A value the reference rejects counts as on, so a typo cannot turn off the
/// team isolation that depends on it.
pub fn multi_team() -> bool {
    get("core", "multi_team").is_some_and(|value| parse_bool(&value).unwrap_or(true))
}

/// A configured secret, or `None` when the option is missing, empty or still the value the config
/// template leaves in place. Upstream expands those placeholders to a generated or empty value;
/// returning the literal would make the secret a public constant.
pub fn secret(section: &str, key: &str) -> Option<String> {
    get(section, key)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty() && !is_placeholder(value))
}

fn is_placeholder(value: &str) -> bool {
    matches!(value, "{JWT_SECRET_KEY}" | "{SECRET_KEY}" | "{FERNET_KEY}")
}

/// Line structlog writes when an option is missing; it goes to stdout, not stderr, and the
/// command still exits 0 (`airflow config get-value core does_not_exist`).
pub fn missing_line(section: &str, key: &str) -> String {
    // Python lowers the names before lookup and prints the lowered form; `İ` becomes `i̇`.
    let section = section.to_lowercase();
    let key = key.to_lowercase();
    format!(
        "{} [warning  ] section/key [{section}/{key}] not found in config [airflow._shared.configuration.parser] loc=parser.py:1463\n",
        Utc::now().format("%Y-%m-%dT%H:%M:%S%.6fZ")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn list_has_50_sections_and_600_lines() {
        let text = list_output();
        assert_eq!(text.lines().count(), 600);
        assert_eq!(text.lines().filter(|l| l.starts_with('[')).count(), 50);
    }

    #[test]
    fn ini_parser_keeps_sections_and_values() {
        let map = parse_ini("[core]\nexecutor = CeleryExecutor\n# x = 1\n[smtp]\nsmtp_port = 25\n");
        assert_eq!(
            map.get(&("core".to_string(), "executor".to_string())),
            Some(&"CeleryExecutor".to_string())
        );
        assert_eq!(map.len(), 2);
    }

    #[test]
    fn defaults_expand_airflow_home() {
        assert_eq!(
            defaults()["core"]["dags_folder"]["default"].as_str(),
            Some("{AIRFLOW_HOME}/dags")
        );
        assert_eq!(
            expand_with("{AIRFLOW_HOME}/dags", "/opt/airflow"),
            "/opt/airflow/dags"
        );
    }

    #[test]
    fn names_are_lowered_like_python() {
        assert!(missing_line("İstanbul", "executor").contains("[i̇stanbul/executor]"));
    }

    #[test]
    fn booleans_parse_like_the_reference() {
        for value in ["t", "T", "true", " True ", "1", "true # on"] {
            assert_eq!(parse_bool(value), Some(true), "{value:?}");
        }
        for value in ["f", "false", "FALSE", "0", "false # true"] {
            assert_eq!(parse_bool(value), Some(false), "{value:?}");
        }
        for value in ["", "yes", "y", "on", "no", "off", "# true"] {
            assert_eq!(parse_bool(value), None, "{value:?}");
        }
    }

    #[test]
    fn unknown_option_is_none() {
        assert_eq!(get("core", "does_not_exist"), None);
    }

    #[test]
    fn template_placeholders_are_not_secrets() {
        for value in ["{JWT_SECRET_KEY}", "{SECRET_KEY}", "{FERNET_KEY}"] {
            assert!(is_placeholder(value));
        }
        assert!(!is_placeholder("hunter2"));
        assert!(!is_placeholder(""));
    }
}
