//! Shared Pools/Variables/Connections reads and pool writes.
//!
//! These are the functions the REST front door (`/api/v2/{pools,variables,connections}`) and the
//! Dioxus server functions call. The SQL and DTOs stay in `airflow-conn`; this module is the one
//! in-process entry point so both callers cannot drift. The bodies are byte-identical to the REST
//! responses because they return the same domain types.

use airflow_conn::{
    ConnectionCollection, ConnectionListParams, ConnectionResponse, PoolCollection, PoolResponse,
    VariableCollection,
};
use airflow_ui_api::dto::admin::ConnectionTestResponse;
use serde::{Deserialize, Serialize};

use crate::error::ApiError;

pub async fn pools() -> Result<PoolCollection, ApiError> {
    airflow_conn::pools().await.map_err(ApiError::Internal)
}

/// `GET /api/v2/pools` with the page's filters, ordering and pagination.
pub async fn pools_page(params: &airflow_conn::PoolListParams) -> Result<PoolCollection, ApiError> {
    airflow_conn::pools_page(params)
        .await
        .map_err(ApiError::Internal)
}

/// `POST /api/v2/pools` (`routes/public/pools.py:173-181`).
pub async fn create_pool(
    name: &str,
    slots: i64,
    description: Option<&str>,
    include_deferred: bool,
) -> Result<PoolResponse, ApiError> {
    airflow_conn::insert_pool(name, slots, description, include_deferred)
        .await
        .map_err(ApiError::Internal)
}

/// `PATCH /api/v2/pools/{pool_name}` (`routes/public/pools.py:140-171`).
pub async fn update_pool(
    name: &str,
    slots: Option<i64>,
    description: Option<Option<&str>>,
    include_deferred: Option<bool>,
) -> Result<PoolResponse, ApiError> {
    airflow_conn::update_pool(name, slots, description, include_deferred)
        .await
        .map_err(ApiError::Internal)
}

/// `DELETE /api/v2/pools/{pool_name}`; `false` when the row was absent (`:53-81`).
pub async fn delete_pool(name: &str) -> Result<bool, ApiError> {
    airflow_conn::delete_pool(name)
        .await
        .map_err(ApiError::Internal)
}

pub async fn variables() -> Result<VariableCollection, ApiError> {
    airflow_conn::variables().await.map_err(ApiError::Internal)
}

pub async fn connections() -> Result<ConnectionCollection, ApiError> {
    airflow_conn::connections()
        .await
        .map_err(ApiError::Internal)
}

/// `GET /api/v2/connections` with the page's filter, sort and pagination parameters.
pub async fn connections_page(
    params: &ConnectionListParams,
) -> Result<ConnectionCollection, ApiError> {
    airflow_conn::connections_page(params)
        .await
        .map_err(ApiError::Internal)
}

/// A full connection body, used by create. Update fields are optional so an omitted field is not
/// written (`model_fields_set`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ConnectionWrite {
    pub connection_id: String,
    pub conn_type: String,
    pub description: Option<String>,
    pub host: Option<String>,
    pub login: Option<String>,
    pub password: Option<String>,
    pub schema: Option<String>,
    pub port: Option<i32>,
    pub extra: Option<String>,
}

/// `PATCH /api/v2/connections/{connection_id}` body. `None` leaves the field alone; the inner
/// `None` clears it, matching `update_orm_from_pydantic` with a `update_mask`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ConnectionUpdate {
    pub conn_type: String,
    pub description: Option<Option<String>>,
    pub host: Option<Option<String>>,
    pub login: Option<Option<String>>,
    pub password: Option<String>,
    pub schema: Option<Option<String>>,
    pub port: Option<Option<i32>>,
    pub extra: Option<Option<String>>,
}

/// `POST /api/v2/connections` (`routes/public/connections.py:269-280`).
pub async fn create_connection(body: &ConnectionWrite) -> Result<ConnectionResponse, ApiError> {
    airflow_conn::insert_connection(
        &body.connection_id,
        &body.conn_type,
        body.description.as_deref(),
        body.host.as_deref(),
        body.login.as_deref(),
        body.password.as_deref(),
        body.schema.as_deref(),
        body.port,
        body.extra.as_deref(),
    )
    .await
    .map_err(ApiError::Internal)
}

/// `PATCH /api/v2/connections/{connection_id}` (`routes/public/connections.py:300-334`).
pub async fn update_connection(
    name: &str,
    body: &ConnectionUpdate,
) -> Result<ConnectionResponse, ApiError> {
    airflow_conn::update_connection(
        name,
        &body.conn_type,
        body.description.as_ref().map(|value| value.as_deref()),
        body.host.as_ref().map(|value| value.as_deref()),
        body.login.as_ref().map(|value| value.as_deref()),
        body.password.as_deref(),
        body.schema.as_ref().map(|value| value.as_deref()),
        body.port,
        body.extra.as_ref().map(|value| value.as_deref()),
    )
    .await
    .map_err(ApiError::Internal)
}

/// `DELETE /api/v2/connections/{connection_id}`; `false` when the row was absent.
pub async fn delete_connection(name: &str) -> Result<bool, ApiError> {
    airflow_conn::delete_connection_row(name)
        .await
        .map_err(ApiError::Internal)
}

/// `PATCH /api/v2/connections` with the UI's single bulk delete action
/// (`services/public/connections.py:112-144`). The default `action_on_non_existence=fail` deletes
/// nothing when any id is missing.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct BulkDeleteResult {
    pub success: Vec<String>,
    #[serde(default)]
    pub errors: Vec<BulkDeleteError>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BulkDeleteError {
    pub error: String,
    pub status_code: u16,
}

pub async fn bulk_delete_connections(
    connection_ids: &[String],
) -> Result<BulkDeleteResult, ApiError> {
    let mut missing = Vec::new();
    for connection_id in connection_ids {
        if !airflow_conn::connection_exists(connection_id)
            .await
            .map_err(ApiError::Internal)?
        {
            missing.push(connection_id.clone());
        }
    }
    if !missing.is_empty() {
        missing.sort();
        let list = missing
            .iter()
            .map(|id| format!("\"{id}\""))
            .collect::<Vec<_>>()
            .join(", ");
        return Ok(BulkDeleteResult {
            success: Vec::new(),
            errors: vec![BulkDeleteError {
                error: format!(
                    "The connections with these connection_ids: {{{list}}} were not found."
                ),
                status_code: 404,
            }],
        });
    }
    if !airflow_conn::delete_connections(connection_ids)
        .await
        .map_err(ApiError::Internal)?
    {
        // A row disappeared between the existence check and the transaction.
        return Ok(BulkDeleteResult {
            success: Vec::new(),
            errors: vec![BulkDeleteError {
                error: "The connections were not found.".to_string(),
                status_code: 404,
            }],
        });
    }
    Ok(BulkDeleteResult {
        success: connection_ids.to_vec(),
        errors: Vec::new(),
    })
}

/// `GET /ui/connections/hook_meta` (`routes/ui/connections.py:28-36`). Provider hook metadata is
/// Python-defined, so it comes from `scripts/metadata_child.py`, like the providers list.
pub async fn hook_meta() -> Result<String, ApiError> {
    airflow_dags::metadata::hook_meta()
        .await
        .map_err(ApiError::Internal)
}

/// The child's error for a failed test connection (`HTTPException` in the reference).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionTestError {
    pub status: u16,
    pub message: String,
}

/// `POST /api/v2/connections/test` (`routes/public/connections.py:337-435`).
///
/// shortcut: provider hooks are Python-defined; the test runs in `scripts/metadata_child.py`
/// with the same stored-secret merge, like the providers list. Upgrade when hooks have a native
/// registry in the shared crates.
pub async fn test_connection(
    body: serde_json::Value,
) -> Result<ConnectionTestResponse, ConnectionTestError> {
    let raw = airflow_dags::metadata::connection_test(body)
        .await
        .map_err(|error| ConnectionTestError {
            status: 500,
            message: error,
        })?;
    parse_connection_test(&raw)
}

fn parse_connection_test(raw: &str) -> Result<ConnectionTestResponse, ConnectionTestError> {
    let value: serde_json::Value =
        serde_json::from_str(raw).map_err(|error| ConnectionTestError {
            status: 500,
            message: format!("connection test child returned invalid JSON: {error}"),
        })?;
    if let Some(error) = value.get("error") {
        return Err(ConnectionTestError {
            status: error
                .get("status")
                .and_then(serde_json::Value::as_u64)
                .and_then(|status| u16::try_from(status).ok())
                .unwrap_or(500),
            message: error
                .get("message")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("connection test failed")
                .to_string(),
        });
    }
    serde_json::from_value(value).map_err(|error| ConnectionTestError {
        status: 500,
        message: format!("connection test child returned an unexpected body: {error}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The REST glue relies on these being the domain types, not parallel UI DTOs.
    #[test]
    fn domain_types_are_reexported() {
        fn assert_serialize<T: serde::Serialize>() {}
        assert_serialize::<PoolCollection>();
        assert_serialize::<VariableCollection>();
        assert_serialize::<ConnectionCollection>();
    }

    /// The UI client decodes `/api/v2/pools` with `airflow-ui-api`. Both representations must be
    /// byte-identical so the REST response and the server-function response are interchangeable.
    #[test]
    fn ui_dtos_round_trip_the_domain_bytes() {
        let pools = PoolCollection {
            pools: vec![airflow_conn::PoolResponse {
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
        let bytes = pools.to_json();
        let ui: airflow_ui_api::dto::admin::PoolCollection = serde_json::from_str(&bytes).unwrap();
        assert_eq!(serde_json::to_string(&ui).unwrap(), bytes);

        let variables = VariableCollection {
            variables: vec![airflow_conn::VariableResponse {
                key: "k".into(),
                value: Some("v".into()),
                description: None,
                is_encrypted: false,
                team_name: None,
            }],
            total_entries: 1,
        };
        let bytes = variables.to_json();
        let ui: airflow_ui_api::dto::admin::VariableCollection =
            serde_json::from_str(&bytes).unwrap();
        assert_eq!(serde_json::to_string(&ui).unwrap(), bytes);

        let connections = ConnectionCollection {
            connections: vec![airflow_conn::ConnectionResponse {
                connection_id: "c".into(),
                conn_type: "http".into(),
                description: None,
                host: Some("h".into()),
                login: None,
                schema: None,
                port: Some(8080),
                password: Some("***".into()),
                extra: Some("{}".into()),
                team_name: None,
            }],
            total_entries: 1,
        };
        let bytes = connections.to_json();
        let ui: airflow_ui_api::dto::admin::ConnectionCollection =
            serde_json::from_str(&bytes).unwrap();
        assert_eq!(serde_json::to_string(&ui).unwrap(), bytes);
    }

    #[test]
    fn connection_test_bodies_map_to_the_response_or_the_child_error() {
        let success = parse_connection_test(r#"{"status":true,"message":"ok"}"#).unwrap();
        assert!(success.status);
        assert_eq!(success.message, "ok");

        let failed = parse_connection_test(r#"{"status":false,"message":"no route"}"#).unwrap();
        assert!(!failed.status);

        let error = parse_connection_test(
            r#"{"error":{"status":403,"message":"Testing connections is disabled"}}"#,
        )
        .unwrap_err();
        assert_eq!(error.status, 403);
        assert_eq!(error.message, "Testing connections is disabled");

        assert_eq!(parse_connection_test("not json").unwrap_err().status, 500);
        assert_eq!(parse_connection_test("{}").unwrap_err().status, 500);
    }
}
