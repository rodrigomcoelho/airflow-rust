//! Pools, Variables, Connections, config, plugins, providers and jobs responses.
//!
//! Sources:
//! `airflow-core/src/airflow/api_fastapi/core_api/datamodels/{pools,variables,connections,config,plugins,providers,job}.py`
//! and the existing native implementation in `crates/airflow-conn/src/port.rs`, which the pool,
//! variable and connection types mirror field for field and in serialization order.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PoolResponse {
    /// Column `pool`; the wire name comes from `serialization_alias="name"`.
    pub name: String,
    pub slots: i64,
    pub description: Option<String>,
    pub include_deferred: bool,
    pub occupied_slots: i64,
    pub running_slots: i64,
    pub queued_slots: i64,
    pub scheduled_slots: i64,
    pub open_slots: i64,
    pub deferred_slots: i64,
    pub team_name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PoolCollection {
    pub pools: Vec<PoolResponse>,
    pub total_entries: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VariableResponse {
    pub key: String,
    /// The model field is `val` with `alias="value"`.
    pub value: Option<String>,
    pub description: Option<String>,
    pub is_encrypted: bool,
    pub team_name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VariableCollection {
    pub variables: Vec<VariableResponse>,
    pub total_entries: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConnectionResponse {
    /// Column `conn_id`.
    pub connection_id: String,
    pub conn_type: String,
    pub description: Option<String>,
    pub host: Option<String>,
    pub login: Option<String>,
    /// Column `schema`.
    pub schema: Option<String>,
    pub port: Option<i64>,
    pub password: Option<String>,
    /// JSON text, already redacted and re-dumped by the API.
    pub extra: Option<String>,
    pub team_name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConnectionCollection {
    pub connections: Vec<ConnectionResponse>,
    pub total_entries: i64,
}

/// `ConfigOption` (`core_api/datamodels/config.py:25-35`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigOption {
    pub key: String,
    /// A string with `display_source=False`; upstream's tuple form is only used when the caller
    /// asks for the source.
    pub value: String,
}

/// `ConfigSection` (`core_api/datamodels/config.py:38-52`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigSection {
    pub name: String,
    pub options: Vec<ConfigOption>,
}

/// `Config` (`core_api/datamodels/config.py:55-64`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Config {
    pub sections: Vec<ConfigSection>,
}

/// `ProviderResponse` (`core_api/datamodels/providers.py:24-30`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderResponse {
    pub package_name: String,
    pub description: String,
    pub version: String,
    pub documentation_url: Option<String>,
}

/// `ProviderCollectionResponse` (`core_api/datamodels/providers.py:33-38`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderCollection {
    pub providers: Vec<ProviderResponse>,
    pub total_entries: i64,
}

/// `PluginImportErrorResponse` (`core_api/datamodels/plugins.py:166-171`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginImportError {
    pub source: String,
    pub error: String,
}

/// `PluginImportErrorCollectionResponse` (`core_api/datamodels/plugins.py:174-179`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginImportErrorCollection {
    pub import_errors: Vec<PluginImportError>,
    pub total_entries: i64,
}

/// `JobResponse` (`core_api/datamodels/job.py:26-43`).
///
/// The timestamps stay strings: the API's UTC ISO-8601 form is what [`airflow_ui_kit::Time`]
/// parses, and SQL rows are formatted once on the server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobResponse {
    pub id: i64,
    pub dag_id: Option<String>,
    pub state: Option<String>,
    pub job_type: Option<String>,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub latest_heartbeat: Option<String>,
    pub executor_class: Option<String>,
    pub hostname: Option<String>,
    pub unixname: Option<String>,
    #[serde(default)]
    pub team_names: Vec<String>,
    #[serde(default)]
    pub bundle_names: Option<Vec<String>>,
    #[serde(default)]
    pub dag_display_name: Option<String>,
}

/// `JobCollectionResponse` (`core_api/datamodels/job.py:46-50`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobCollection {
    pub jobs: Vec<JobResponse>,
    pub total_entries: i64,
}

/// `ConnectionTestResponse` (`datamodels/connections.py:133-137`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConnectionTestResponse {
    pub status: bool,
    pub message: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_json_matches_the_reference_shape() {
        let collection = PoolCollection {
            pools: vec![PoolResponse {
                name: "default_pool".into(),
                slots: 128,
                description: None,
                include_deferred: false,
                occupied_slots: 1,
                running_slots: 1,
                queued_slots: 0,
                scheduled_slots: 0,
                open_slots: 127,
                deferred_slots: 0,
                team_name: None,
            }],
            total_entries: 1,
        };
        assert_eq!(
            serde_json::to_string(&collection).unwrap(),
            r#"{"pools":[{"name":"default_pool","slots":128,"description":null,"include_deferred":false,"occupied_slots":1,"running_slots":1,"queued_slots":0,"scheduled_slots":0,"open_slots":127,"deferred_slots":0,"team_name":null}],"total_entries":1}"#
        );
    }

    #[test]
    fn variable_json_round_trips() {
        let value =
            r#"{"key":"k","value":"v","description":null,"is_encrypted":false,"team_name":null}"#;
        let parsed: VariableResponse = serde_json::from_str(value).unwrap();
        assert_eq!(parsed.key, "k");
        assert_eq!(serde_json::to_string(&parsed).unwrap(), value);
    }

    #[test]
    fn connection_json_round_trips() {
        let value = r#"{"connection_id":"c","conn_type":"http","description":null,"host":"h","login":null,"schema":null,"port":8080,"password":"***","extra":"{}","team_name":null}"#;
        let parsed: ConnectionResponse = serde_json::from_str(value).unwrap();
        assert_eq!(parsed.port, Some(8080));
        assert_eq!(serde_json::to_string(&parsed).unwrap(), value);
    }

    #[test]
    fn config_json_matches_the_reference_shape() {
        let config = Config {
            sections: vec![ConfigSection {
                name: "core".into(),
                options: vec![ConfigOption {
                    key: "dags_folder".into(),
                    value: "/opt/airflow/dags".into(),
                }],
            }],
        };
        assert_eq!(
            serde_json::to_string(&config).unwrap(),
            r#"{"sections":[{"name":"core","options":[{"key":"dags_folder","value":"/opt/airflow/dags"}]}]}"#
        );
    }

    #[test]
    fn job_json_round_trips() {
        let value = r#"{"id":1,"dag_id":null,"state":"running","job_type":"SchedulerJob","start_date":null,"end_date":null,"latest_heartbeat":"2026-01-15T12:00:00Z","executor_class":"LocalExecutor","hostname":"host","unixname":"airflow","team_names":[],"bundle_names":null,"dag_display_name":null}"#;
        let parsed: JobResponse = serde_json::from_str(value).unwrap();
        assert_eq!(parsed.id, 1);
        assert_eq!(parsed.team_names, Vec::<String>::new());
        assert_eq!(serde_json::to_string(&parsed).unwrap(), value);
    }

    #[test]
    fn provider_json_round_trips() {
        let value = r#"{"package_name":"apache-airflow-providers-http","description":"HTTP hooks","version":"5.0.0","documentation_url":null}"#;
        let parsed: ProviderResponse = serde_json::from_str(value).unwrap();
        assert_eq!(parsed.version, "5.0.0");
        assert_eq!(serde_json::to_string(&parsed).unwrap(), value);
    }
}
