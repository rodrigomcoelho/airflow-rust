//! Shared Pools/Variables/Connections reads and pool writes.
//!
//! These are the functions the REST front door (`/api/v2/{pools,variables,connections}`) and the
//! Dioxus server functions call. The SQL and DTOs stay in `airflow-conn`; this module is the one
//! in-process entry point so both callers cannot drift. The bodies are byte-identical to the REST
//! responses because they return the same domain types.

use airflow_conn::{
    ConnectionCollection, PoolCollection, PoolResponse, VariableCollection, VariableResponse,
};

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

/// `GET /api/v2/variables` with the page's filter, sort and pagination parameters.
pub async fn variables_page(
    params: &airflow_conn::VariableListParams,
) -> Result<VariableCollection, ApiError> {
    airflow_conn::variables_page(params)
        .await
        .map_err(ApiError::Internal)
}

/// `PATCH /api/v2/variables/{variable_key}` with `update_mask`: `None` fields are left untouched.
pub async fn update_variable(
    key: &str,
    value: Option<&str>,
    description: Option<Option<&str>>,
) -> Result<Option<VariableResponse>, ApiError> {
    airflow_conn::update_variable_masked(key, value, description)
        .await
        .map_err(ApiError::Internal)
}

/// `BulkActionOnExistence` (`datamodels/common.py:252-258`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum BulkOnExistence {
    #[default]
    Fail,
    Skip,
    Overwrite,
}

/// `BulkActionNotOnExistence` (`datamodels/common.py:260-265`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum BulkOnNonExistence {
    #[default]
    Fail,
    Skip,
}

/// One `VariableBody` in a bulk create (`datamodels/variables.py:52-81`), value already serialized.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BulkVariableInput {
    pub key: String,
    pub value: String,
    pub description: Option<String>,
}

/// `BulkActionResponse` (`datamodels/common.py:339-354`).
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BulkVariableResult {
    pub success: Vec<String>,
    pub errors: Vec<BulkVariableError>,
}

/// A bulk action error: the `error` text the UI shows plus the HTTP status it would have had.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BulkVariableError {
    pub error: String,
    pub status_code: u16,
}

/// `BulkVariableService.handle_bulk_create` (`services/public/variables.py:72-103`).
pub async fn bulk_create_variables(
    entities: &[BulkVariableInput],
    on_existence: BulkOnExistence,
) -> Result<BulkVariableResult, ApiError> {
    let mut existing = std::collections::BTreeSet::new();
    for entity in entities {
        if airflow_conn::variable_exists(&entity.key)
            .await
            .map_err(ApiError::Internal)?
        {
            existing.insert(entity.key.clone());
        }
    }
    let mut result = BulkVariableResult::default();
    if on_existence == BulkOnExistence::Fail && !existing.is_empty() {
        result.errors.push(BulkVariableError {
            error: format!(
                "The variables with these keys: {} already exist.",
                python_set(&existing)
            ),
            status_code: 409,
        });
        return Ok(result);
    }

    for entity in entities {
        let found = existing.contains(&entity.key);
        if found && on_existence == BulkOnExistence::Skip {
            continue;
        }
        let written = if found {
            airflow_conn::update_variable(
                &entity.key,
                &entity.value,
                Some(entity.description.as_deref()),
            )
            .await
        } else {
            airflow_conn::insert_variable(&entity.key, &entity.value, entity.description.as_deref())
                .await
        };
        match written {
            Ok(_) => result.success.push(entity.key.clone()),
            Err(error) => result.errors.push(BulkVariableError {
                error,
                status_code: 500,
            }),
        }
    }
    Ok(result)
}

/// `BulkVariableService.handle_bulk_delete` (`services/public/variables.py:131-156`).
pub async fn bulk_delete_variables(
    keys: &[String],
    on_non_existence: BulkOnNonExistence,
) -> Result<BulkVariableResult, ApiError> {
    let mut missing = std::collections::BTreeSet::new();
    for key in keys {
        if !airflow_conn::variable_exists(key)
            .await
            .map_err(ApiError::Internal)?
        {
            missing.insert(key.clone());
        }
    }
    let mut result = BulkVariableResult::default();
    if on_non_existence == BulkOnNonExistence::Fail && !missing.is_empty() {
        result.errors.push(BulkVariableError {
            error: format!(
                "The variables with these keys: {} were not found.",
                python_set(&missing)
            ),
            status_code: 404,
        });
        return Ok(result);
    }

    for key in keys {
        if missing.contains(key) {
            continue;
        }
        match airflow_conn::delete_variable_row(key)
            .await
            .map_err(ApiError::Internal)?
        {
            true => result.success.push(key.clone()),
            // Deleted by a concurrent request between the existence check and the delete.
            false => result.errors.push(BulkVariableError {
                error: format!("The Variable with key: `{key}` was not found"),
                status_code: 404,
            }),
        }
    }
    Ok(result)
}

/// Python's `set` repr, which the reference embeds in bulk error messages.
fn python_set(keys: &std::collections::BTreeSet<String>) -> String {
    let entries: Vec<String> = keys.iter().map(|key| format!("'{key}'")).collect();
    format!("{{{}}}", entries.join(", "))
}

pub async fn connections() -> Result<ConnectionCollection, ApiError> {
    airflow_conn::connections()
        .await
        .map_err(ApiError::Internal)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bulk_errors_use_the_python_set_repr() {
        let keys = ["a", "b"].iter().map(|key| key.to_string()).collect();
        assert_eq!(python_set(&keys), "{'a', 'b'}");
        let one = ["a"].iter().map(|key| key.to_string()).collect();
        assert_eq!(python_set(&one), "{'a'}");
    }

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
