//! Shared Pools/Variables/Connections reads and pool writes.
//!
//! These are the functions the REST front door (`/api/v2/{pools,variables,connections}`) and the
//! Dioxus server functions call. The SQL and DTOs stay in `airflow-conn`; this module is the one
//! in-process entry point so both callers cannot drift. The bodies are byte-identical to the REST
//! responses because they return the same domain types.

use airflow_conn::{ConnectionCollection, PoolCollection, PoolResponse, VariableCollection};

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
}
