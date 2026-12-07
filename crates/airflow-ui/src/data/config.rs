//! The `/ui/config` values the data layer needs, served natively.
//!
//! Source: `airflow-core/src/airflow/api_fastapi/core_api/routes/ui/config.py:35-75` and
//! `core_api/datamodels/ui/config.py`. That response also carries `theme`,
//! `show_external_log_redirect`, `external_log_name`, `dashboard_alert`,
//! `rerun_with_latest_version` and `test_connection`, which need the theme parser and the task log
//! reader; the shell/config page unit (FND-05/RT-27) adds them. The names here are the exact
//! `ConfigResponse` field names, so adding the missing fields is backwards compatible.
//!
//! The config query is what makes `useAutoRefresh` match the reference: polling is driven by
//! `[api] auto_refresh_interval`, and an unloaded or unset value turns it off
//! (`airflow-core/src/airflow/ui/src/utils/query.ts:43-56`).

use dioxus::prelude::*;
use serde::{Deserialize, Serialize};

use crate::data::client::QueryResult;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::operations::config_key;
use crate::data::refresh::AutoRefresh;
use crate::data::server_fns;

/// One `dashboard_alert` entry (`core_api/common/types.py:UIAlert`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UiAlert {
    pub text: String,
    pub category: String,
}

/// The `GET /ui/config` subset used by the data layer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UiConfig {
    pub enable_swagger_ui: bool,
    pub hide_paused_dags_by_default: bool,
    pub fallback_page_limit: i64,
    pub default_wrap: bool,
    pub auto_refresh_interval: i64,
    pub require_confirmation_dag_change: bool,
    pub instance_name: String,
    pub multi_team: bool,
    /// `DASHBOARD_UIALERTS` from `airflow_local_settings`; the shell/config unit owns the Python
    /// settings reader, so the native config reports the `[api] dashboard_alert` JSON when set.
    #[serde(default)]
    pub dashboard_alert: Vec<UiAlert>,
    /// `[core] test_connection`: `Enabled`, `Disabled` or `Hidden`.
    pub test_connection: String,
    /// `/api/v2/version.version`, used by the Connections empty-state docs link.
    pub version: String,
}

impl UiConfig {
    /// The polling state for this deployment.
    pub fn auto_refresh(&self) -> AutoRefresh {
        AutoRefresh::from_seconds(self.auto_refresh_interval)
    }

    /// Reads the reference options. `[api] auto_refresh_interval` defaults to 3 s in the config
    /// template's defaults; an explicit `0` disables polling.
    #[cfg(feature = "server")]
    pub fn from_config() -> Self {
        Self {
            enable_swagger_ui: config_bool("api", "enable_swagger_ui", true),
            hide_paused_dags_by_default: config_bool("api", "hide_paused_dags_by_default", false),
            fallback_page_limit: config_int("api", "fallback_page_limit", 50),
            default_wrap: config_bool("api", "default_wrap", false),
            auto_refresh_interval: config_int("api", "auto_refresh_interval", 3),
            require_confirmation_dag_change: config_bool(
                "api",
                "require_confirmation_dag_change",
                false,
            ),
            instance_name: airflow_config::get("api", "instance_name")
                .filter(|value| !value.trim().is_empty())
                .unwrap_or_else(|| "Airflow".to_string()),
            multi_team: config_bool("core", "multi_team", false),
            dashboard_alert: dashboard_alerts(),
            test_connection: airflow_config::get("core", "test_connection")
                .unwrap_or_else(|| "Disabled".to_string()),
            version: airflow_version::version_info().version.to_string(),
        }
    }
}

/// `[api] dashboard_alert` as JSON; the reference reads `DASHBOARD_UIALERTS` built by
/// `airflow_local_settings.py`, which the Rust config layer cannot execute yet.
#[cfg(feature = "server")]
fn dashboard_alerts() -> Vec<UiAlert> {
    airflow_config::get("api", "dashboard_alert")
        .and_then(|value| serde_json::from_str(&value).ok())
        .unwrap_or_default()
}

/// `conf.getint`: a malformed value falls back rather than taking the UI down.
#[cfg(feature = "server")]
fn config_int(section: &str, key: &str, default: i64) -> i64 {
    airflow_config::get(section, key)
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(default)
}

/// `conf.getboolean` accepts the same spellings as the Python parser.
#[cfg(feature = "server")]
fn config_bool(section: &str, key: &str, default: bool) -> bool {
    match airflow_config::get(section, key) {
        Some(value) => match value.trim().to_ascii_lowercase().as_str() {
            "true" | "t" | "yes" | "y" | "on" | "1" => true,
            "false" | "f" | "no" | "n" | "off" | "0" | "" => false,
            _ => default,
        },
        None => default,
    }
}

/// `useConfigServiceGetConfigs` (`queries/useConfig.tsx:18-24`), cached for the default 5 minutes.
pub fn use_config() -> Result<QueryResult<UiConfig>, RenderError> {
    use_query(
        config_key(),
        || async {
            server_fns::config()
                .await
                .map_err(QueryError::from_server_fn)
        },
        QueryOptions::default(),
    )
}

/// `[api] auto_refresh_interval` for the current deployment.
///
/// The config error is not propagated: a missing config leaves polling off, exactly like the
/// upstream hook reading `undefined`.
pub fn use_auto_refresh() -> Result<AutoRefresh, RenderError> {
    let config = use_config()?;
    Ok(config
        .data
        .as_ref()
        .map(UiConfig::auto_refresh)
        .unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_wire_shape_uses_the_config_response_names() {
        let config = UiConfig {
            enable_swagger_ui: true,
            hide_paused_dags_by_default: false,
            fallback_page_limit: 50,
            default_wrap: false,
            auto_refresh_interval: 3,
            require_confirmation_dag_change: false,
            instance_name: "Airflow".into(),
            multi_team: false,
            dashboard_alert: Vec::new(),
            test_connection: "Disabled".into(),
            version: "3.4.0".into(),
        };
        let json = serde_json::to_value(&config).unwrap();
        for field in [
            "enable_swagger_ui",
            "hide_paused_dags_by_default",
            "fallback_page_limit",
            "default_wrap",
            "auto_refresh_interval",
            "require_confirmation_dag_change",
            "instance_name",
            "multi_team",
            "test_connection",
            "version",
        ] {
            assert!(json.get(field).is_some(), "missing {field}");
        }
        assert_eq!(config.auto_refresh().seconds(), Some(3));
    }

    #[test]
    fn zero_disables_auto_refresh() {
        let mut config = UiConfig {
            enable_swagger_ui: false,
            hide_paused_dags_by_default: false,
            fallback_page_limit: 50,
            default_wrap: false,
            auto_refresh_interval: 0,
            require_confirmation_dag_change: false,
            instance_name: "Airflow".into(),
            multi_team: false,
            dashboard_alert: Vec::new(),
            test_connection: "Disabled".into(),
            version: "3.4.0".into(),
        };
        assert_eq!(config.auto_refresh().base(), None);
        config.auto_refresh_interval = 7;
        assert_eq!(
            config.auto_refresh().base(),
            Some(std::time::Duration::from_secs(7))
        );
    }
}
