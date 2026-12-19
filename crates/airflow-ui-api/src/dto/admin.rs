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

/// `ConnectionTestBody` (`core_api/datamodels/connections.py:291-340`).
///
/// `conn_type` is optional; the other nullable fields keep absent (`None`) distinct from an
/// explicit JSON `null` (`Some(None)`) because `is_stored_connection()` checks `model_fields_set`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectionTestBody {
    pub connection_id: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present"
    )]
    pub conn_type: Option<Option<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present"
    )]
    pub description: Option<Option<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present"
    )]
    pub host: Option<Option<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present"
    )]
    pub login: Option<Option<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present"
    )]
    pub schema: Option<Option<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present"
    )]
    pub port: Option<Option<i32>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present"
    )]
    pub password: Option<Option<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present"
    )]
    pub extra: Option<Option<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present"
    )]
    pub team_name: Option<Option<String>>,
}

impl ConnectionTestBody {
    /// The stored-connection form: only `connection_id`, every other field omitted.
    pub fn stored(connection_id: impl Into<String>) -> Self {
        Self {
            connection_id: connection_id.into(),
            ..Self::default()
        }
    }
}

fn deserialize_present<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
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
    fn connection_test_body_preserves_absent_and_null_fields() {
        let stored: ConnectionTestBody = serde_json::from_str(r#"{"connection_id":"c"}"#).unwrap();
        assert_eq!(stored, ConnectionTestBody::stored("c"));
        assert_eq!(
            serde_json::to_string(&stored).unwrap(),
            r#"{"connection_id":"c"}"#
        );

        let complete: ConnectionTestBody = serde_json::from_str(
            r#"{"connection_id":"c","conn_type":"http","host":null,"login":null,"schema":null,"port":null,"password":null,"extra":null}"#,
        )
        .unwrap();
        assert_eq!(complete.conn_type, Some(Some("http".to_string())));
        assert_eq!(complete.host, Some(None));
        assert_eq!(complete.description, None);
        assert_eq!(complete.team_name, None);
        assert_eq!(
            serde_json::to_string(&complete).unwrap(),
            r#"{"connection_id":"c","conn_type":"http","host":null,"login":null,"schema":null,"port":null,"password":null,"extra":null}"#
        );
        assert!(
            serde_json::from_str::<ConnectionTestBody>(r#"{"connection_id":"c","unknown":1}"#)
                .is_err()
        );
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
