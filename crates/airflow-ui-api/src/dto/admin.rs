//! Pools, Variables and Connections responses (`/api/v2/{pools,variables,connections}`).
//!
//! Sources: `airflow-core/src/airflow/api_fastapi/core_api/datamodels/{pools,variables,connections}.py`
//! and the existing native implementation in `crates/airflow-conn/src/port.rs`, which these types
//! mirror field for field and in serialization order.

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
}
