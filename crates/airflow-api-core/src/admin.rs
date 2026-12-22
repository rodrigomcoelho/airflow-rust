//! Shared Pools/Variables/Connections reads and pool writes.
//!
//! These are the functions the REST front door (`/api/v2/{pools,variables,connections}`) and the
//! Dioxus server functions call. The SQL and DTOs stay in `airflow-conn`; this module is the one
//! in-process entry point so both callers cannot drift. The bodies are byte-identical to the REST
//! responses because they return the same domain types.

use airflow_auth::Claims;
use airflow_conn::{
    ConnectionCollection, ConnectionListParams, ConnectionResponse, PoolCollection, PoolResponse,
    VariableCollection, VariableResponse,
};
use airflow_ui_api::dto::admin::ConnectionTestResponse;
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::error::ApiError;

pub async fn pools() -> Result<PoolCollection, ApiError> {
    airflow_conn::pools().await.map_err(ApiError::Internal)
}

/// `GET /api/v2/pools` with the page's filters, ordering and pagination.
pub async fn pools_page(params: &airflow_conn::PoolListParams) -> Result<PoolCollection, ApiError> {
    pools_page_scoped(params, None).await
}

/// [`pools_page`] scoped to the teams a multi-team caller may read.
pub async fn pools_page_scoped(
    params: &airflow_conn::PoolListParams,
    teams: Option<&[String]>,
) -> Result<PoolCollection, ApiError> {
    airflow_conn::pools_page_scoped(params, teams)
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
    airflow_conn::insert_pool(name, slots, description, include_deferred, None)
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
    airflow_conn::update_pool(name, slots, description, include_deferred, None)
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
    variables_page_scoped(params, None).await
}

/// [`variables_page`] scoped to the teams a multi-team caller may read.
pub async fn variables_page_scoped(
    params: &airflow_conn::VariableListParams,
    teams: Option<&[String]>,
) -> Result<VariableCollection, ApiError> {
    airflow_conn::variables_page_scoped(params, teams)
        .await
        .map_err(ApiError::Internal)
}

/// `PATCH /api/v2/variables/{variable_key}` with `update_mask`: `None` fields are left untouched.
pub async fn update_variable(
    key: &str,
    value: Option<&str>,
    description: Option<Option<&str>>,
) -> Result<Option<VariableResponse>, ApiError> {
    airflow_conn::update_variable_masked(key, value, description, None)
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
            airflow_conn::insert_variable(
                &entity.key,
                &entity.value,
                entity.description.as_deref(),
                None,
            )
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

/// `GET /api/v2/connections` with the page's filter, sort and pagination parameters.
pub async fn connections_page(
    params: &ConnectionListParams,
) -> Result<ConnectionCollection, ApiError> {
    connections_page_scoped(params, None).await
}

/// [`connections_page`] scoped to the teams a multi-team caller may read.
pub async fn connections_page_scoped(
    params: &ConnectionListParams,
    teams: Option<&[String]>,
) -> Result<ConnectionCollection, ApiError> {
    airflow_conn::connections_page_scoped(params, teams)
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
        None,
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
        None,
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

// ---------------------------------------------------------------------------------------------
// REST bulk actions (`PATCH /api/v2/variables`, `PATCH /api/v2/connections`)
// ---------------------------------------------------------------------------------------------

/// One `VariableBody` of a REST bulk action, with `model_fields_set` preserved for update actions.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RestVariableEntity {
    pub key: String,
    pub value: String,
    pub description: Option<Option<String>>,
    pub team_name: Option<Option<String>>,
}

fn bulk_error(error: impl Into<String>, status_code: u16) -> airflow_dags::bulk::BulkActionError {
    airflow_dags::bulk::BulkActionError::new(error, status_code)
}

/// `BulkVariableService.handle_bulk_create` (`services/public/variables.py:80-115`).
pub async fn bulk_create_variables_rest(
    entities: &[RestVariableEntity],
    on_existence: BulkOnExistence,
) -> Result<airflow_dags::bulk::BulkActionResult, ApiError> {
    let mut to_create: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for entity in entities {
        to_create.insert(entity.key.clone());
    }
    let mut matched: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for key in &to_create {
        if airflow_conn::variable_exists(key)
            .await
            .map_err(ApiError::Internal)?
        {
            matched.insert(key.clone());
        }
    }
    let mut result = airflow_dags::bulk::BulkActionResult::default();
    if on_existence == BulkOnExistence::Fail && !matched.is_empty() {
        result.errors.push(bulk_error(
            format!(
                "The variables with these keys: {} already exist.",
                python_set(&matched)
            ),
            409,
        ));
        return Ok(result);
    }
    let create_keys: std::collections::BTreeSet<String> = match on_existence {
        BulkOnExistence::Skip => to_create.difference(&matched).cloned().collect(),
        _ => to_create,
    };
    for entity in entities {
        if !create_keys.contains(&entity.key) {
            continue;
        }
        let description = entity
            .description
            .as_ref()
            .and_then(|value| value.as_deref());
        match airflow_conn::upsert_variable_bulk(&entity.key, &entity.value, description).await {
            Ok(()) => result.success.push(entity.key.clone()),
            Err(_) => {
                // The reference raises out of the request on a database error.
                return Err(ApiError::Internal("database error".to_string()));
            }
        }
    }
    Ok(result)
}

/// `BulkVariableService.handle_bulk_update` (`services/public/variables.py:117-155`).
pub async fn bulk_update_variables_rest(
    entities: &[RestVariableEntity],
    update_mask: Option<&[String]>,
    on_non_existence: BulkOnNonExistence,
) -> Result<airflow_dags::bulk::BulkActionResult, ApiError> {
    let mut to_update: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for entity in entities {
        to_update.insert(entity.key.clone());
    }
    let mut existing: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for key in &to_update {
        if airflow_conn::variable_exists(key)
            .await
            .map_err(ApiError::Internal)?
        {
            existing.insert(key.clone());
        }
    }
    let mut result = airflow_dags::bulk::BulkActionResult::default();
    let missing: std::collections::BTreeSet<String> =
        to_update.difference(&existing).cloned().collect();
    if on_non_existence == BulkOnNonExistence::Fail && !missing.is_empty() {
        result.errors.push(bulk_error(
            format!(
                "The variables with these keys: {} were not found.",
                python_set(&missing)
            ),
            404,
        ));
        return Ok(result);
    }
    let update_keys: std::collections::BTreeSet<String> = match on_non_existence {
        BulkOnNonExistence::Skip => existing.clone(),
        _ => to_update,
    };
    let mask_truthy = update_mask.is_some_and(|mask| !mask.is_empty());
    if mask_truthy {
        let mask = update_mask.unwrap_or_default();
        if mask.iter().any(|field| field == "key") {
            let restricted = std::collections::BTreeSet::from(["key".to_string()]);
            result.errors.push(bulk_error(
                format!(
                    "Update not allowed: the following fields are immutable and cannot be modified: {}",
                    python_set(&restricted)
                ),
                400,
            ));
            return Ok(result);
        }
    }
    let mask = update_mask.unwrap_or_default();
    let applies = |field: &str| !mask_truthy || mask.iter().any(|item| item == field);
    for entity in entities {
        if !update_keys.contains(&entity.key) {
            continue;
        }
        let value = applies("value").then_some(entity.value.as_str());
        let description = if applies("description") {
            entity.description.as_ref().map(|value| value.as_deref())
        } else {
            None
        };
        let team_name = if applies("team_name") {
            entity.team_name.as_ref().map(|value| value.as_deref())
        } else {
            None
        };
        match airflow_conn::update_variable_masked(&entity.key, value, description, team_name).await
        {
            Ok(Some(_)) => result.success.push(entity.key.clone()),
            Ok(None) => {}
            Err(_) => return Err(ApiError::Internal("database error".to_string())),
        }
    }
    Ok(result)
}

/// `BulkVariableService.handle_bulk_delete` (`services/public/variables.py:157-185`).
pub async fn bulk_delete_variables_rest(
    keys: &[String],
    on_non_existence: BulkOnNonExistence,
) -> Result<airflow_dags::bulk::BulkActionResult, ApiError> {
    let to_delete: std::collections::BTreeSet<String> = keys.iter().cloned().collect();
    let mut existing: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for key in &to_delete {
        if airflow_conn::variable_exists(key)
            .await
            .map_err(ApiError::Internal)?
        {
            existing.insert(key.clone());
        }
    }
    let missing: std::collections::BTreeSet<String> =
        to_delete.difference(&existing).cloned().collect();
    let mut result = airflow_dags::bulk::BulkActionResult::default();
    if on_non_existence == BulkOnNonExistence::Fail && !missing.is_empty() {
        result.errors.push(bulk_error(
            format!(
                "The variables with these keys: {} were not found.",
                python_set(&missing)
            ),
            404,
        ));
        return Ok(result);
    }
    let delete_keys: std::collections::BTreeSet<String> = match on_non_existence {
        BulkOnNonExistence::Skip => existing.clone(),
        _ => to_delete,
    };
    for key in &delete_keys {
        if existing.contains(key) {
            airflow_conn::delete_variable_row(key)
                .await
                .map_err(ApiError::Internal)?;
            result.success.push(key.clone());
        }
    }
    Ok(result)
}

/// `BulkConnectionService.handle_bulk_create` (`services/public/connections.py:112-145`).
pub async fn bulk_create_connections_rest(
    entities: &[airflow_conn::ConnectionBulkBody],
    on_existence: BulkOnExistence,
) -> Result<airflow_dags::bulk::BulkActionResult, ApiError> {
    let mut ids: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for entity in entities {
        ids.insert(entity.connection_id.clone());
    }
    let mut matched: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for id in &ids {
        if airflow_conn::connection_exists(id)
            .await
            .map_err(ApiError::Internal)?
        {
            matched.insert(id.clone());
        }
    }
    let mut result = airflow_dags::bulk::BulkActionResult::default();
    if on_existence == BulkOnExistence::Fail && !matched.is_empty() {
        result.errors.push(bulk_error(
            format!(
                "The connections with these connection_ids: {} already exist.",
                python_set(&matched)
            ),
            409,
        ));
        return Ok(result);
    }
    let create_ids: std::collections::BTreeSet<String> = match on_existence {
        BulkOnExistence::Skip => ids.difference(&matched).cloned().collect(),
        _ => ids,
    };
    for entity in entities {
        if !create_ids.contains(&entity.connection_id) {
            continue;
        }
        let written = if matched.contains(&entity.connection_id) {
            airflow_conn::overwrite_connection_bulk(&entity.connection_id, entity).await
        } else {
            airflow_conn::insert_connection_bulk(entity).await
        };
        if written.is_err() {
            return Err(ApiError::Internal("database error".to_string()));
        }
        result.success.push(entity.connection_id.clone());
    }
    Ok(result)
}

/// `BulkConnectionService.handle_bulk_update` (`services/public/connections.py:147-186`).
pub async fn bulk_update_connections_rest(
    entities: &[airflow_conn::ConnectionBulkBody],
    on_non_existence: BulkOnNonExistence,
) -> Result<airflow_dags::bulk::BulkActionResult, ApiError> {
    let mut ids: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for entity in entities {
        ids.insert(entity.connection_id.clone());
    }
    let mut existing: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for id in &ids {
        if airflow_conn::connection_exists(id)
            .await
            .map_err(ApiError::Internal)?
        {
            existing.insert(id.clone());
        }
    }
    let missing: std::collections::BTreeSet<String> = ids.difference(&existing).cloned().collect();
    let mut result = airflow_dags::bulk::BulkActionResult::default();
    if on_non_existence == BulkOnNonExistence::Fail && !missing.is_empty() {
        result.errors.push(bulk_error(
            format!(
                "The connections with these connection_ids: {} were not found.",
                python_set(&missing)
            ),
            404,
        ));
        return Ok(result);
    }
    let update_ids: std::collections::BTreeSet<String> = match on_non_existence {
        BulkOnNonExistence::Skip => existing.clone(),
        _ => ids,
    };
    for entity in entities {
        if !update_ids.contains(&entity.connection_id) {
            continue;
        }
        if !existing.contains(&entity.connection_id) {
            result.errors.push(
                airflow_dags::bulk::BulkActionError::without_status(format!(
                    "[{{'type': 'value_error', 'loc': [], 'msg': 'Value error, The Connection with connection_id: `{}` was not found', 'input': {{'connection_id': '{}'}}, 'ctx': {{'error': {{}}}}}}]",
                    entity.connection_id, entity.connection_id
                )),
            );
            continue;
        }
        if airflow_conn::update_connection_bulk(&entity.connection_id, entity)
            .await
            .is_err()
        {
            return Err(ApiError::Internal("database error".to_string()));
        }
        result.success.push(entity.connection_id.clone());
    }
    Ok(result)
}

/// `BulkConnectionService.handle_bulk_delete` (`services/public/connections.py:188-217`).
pub async fn bulk_delete_connections_rest(
    keys: &[String],
    on_non_existence: BulkOnNonExistence,
) -> Result<airflow_dags::bulk::BulkActionResult, ApiError> {
    let to_delete: std::collections::BTreeSet<String> = keys.iter().cloned().collect();
    let mut existing: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for id in &to_delete {
        if airflow_conn::connection_exists(id)
            .await
            .map_err(ApiError::Internal)?
        {
            existing.insert(id.clone());
        }
    }
    let missing: std::collections::BTreeSet<String> =
        to_delete.difference(&existing).cloned().collect();
    let mut result = airflow_dags::bulk::BulkActionResult::default();
    if on_non_existence == BulkOnNonExistence::Fail && !missing.is_empty() {
        result.errors.push(bulk_error(
            format!(
                "The connections with these connection_ids: {} were not found.",
                python_set(&missing)
            ),
            404,
        ));
        return Ok(result);
    }
    let delete_ids: std::collections::BTreeSet<String> = match on_non_existence {
        BulkOnNonExistence::Skip => existing.clone(),
        _ => to_delete,
    };
    for id in &delete_ids {
        if existing.contains(id) {
            airflow_conn::delete_connection_row(id)
                .await
                .map_err(ApiError::Internal)?;
            result.success.push(id.clone());
        }
    }
    Ok(result)
}

/// `GET /ui/connections/hook_meta` (`routes/ui/connections.py:28-36`). Provider hook metadata is
/// Python-defined, so it comes from `scripts/metadata_child.py`, like the providers list.
pub async fn hook_meta() -> Result<String, ApiError> {
    airflow_dags::metadata::hook_meta()
        .await
        .map_err(ApiError::Internal)
}

/// The child's error for a failed test connection (`HTTPException`/`RequestValidationError` in the
/// reference). `body` carries the complete FastAPI validation response when the child rejected
/// the body shape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionTestError {
    pub status: u16,
    pub message: String,
    pub body: Option<serde_json::Value>,
}

/// The per-connection half of `is_authorized_connection(method="GET", details=ConnectionDetails)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionTestAccess {
    pub can_read: bool,
    /// Teams of a non-admin SimpleAuthManager caller; `None` is admin/FAB/unrestricted.
    pub team_scope: Option<Vec<String>>,
}

impl ConnectionTestAccess {
    /// Whether the caller may test/read a stored connection owned by `team_name`.
    pub fn allows_team(&self, team_name: Option<&str>) -> bool {
        if !self.can_read {
            return false;
        }
        match (self.team_scope.as_deref(), team_name) {
            (Some(teams), Some(team)) if !team.is_empty() => teams.iter().any(|item| item == team),
            _ => true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionTestPermissions {
    /// `requires_access_connection(method="POST")`: FAB's `can_create`, or Simple's OP role.
    pub route_allowed: bool,
    pub access: ConnectionTestAccess,
}

/// Authorization facts for both the REST route and the `/ui/api/connections/test` server function.
pub async fn connection_test_permissions(
    claims: &Claims,
) -> Result<ConnectionTestPermissions, ApiError> {
    let permissions = airflow_fab::authorize::Permissions::for_claims(claims)
        .await
        .map_err(ApiError::Internal)?;
    let simple = airflow_auth::simple::enabled();
    let route_allowed = if simple {
        // SimpleAuthManager's Connections read and write role is OP; team-restricted writes are
        // stripped from `Permissions`, so the read grant is the route's role check.
        permissions.has("can_read", "Connections")
    } else {
        permissions.has("can_create", "Connections")
    };
    let team_scope = if simple && airflow_config::multi_team() {
        match airflow_auth::simple::User::from_claims(claims) {
            Some(user) if !user.is_admin() => Some(user.teams),
            Some(_) => None,
            None => Some(Vec::new()),
        }
    } else {
        None
    };
    Ok(ConnectionTestPermissions {
        route_allowed,
        access: ConnectionTestAccess {
            can_read: permissions.has("can_read", "Connections"),
            team_scope,
        },
    })
}

#[derive(Debug)]
enum ChildConnectionTest {
    Response(ConnectionTestResponse),
    Stored {
        connection_id: String,
        team_name: Option<String>,
    },
}

fn connection_test_internal() -> ConnectionTestError {
    ConnectionTestError {
        status: 500,
        message: "Internal Server Error".to_string(),
        body: None,
    }
}

fn connection_test_not_found(connection_id: &str) -> ConnectionTestError {
    ConnectionTestError {
        status: 404,
        message: format!("The Connection with connection_id: `{connection_id}` was not found"),
        body: None,
    }
}

/// `POST /api/v2/connections/test` (`routes/public/connections.py:324-390`).
///
/// The body validation, `[core] test_connection` gate and stored-vs-transient decision are
/// native. Only the provider hook boundary (`Connection.get_connection_from_secrets` for a
/// stored connection and `Connection.test_connection()`) runs in a short-lived metadata child.
/// `RUST_API_METADATA_REFERENCE=1` keeps the previous two-call Python child flow for A/B.
pub async fn test_connection(
    body: serde_json::Value,
    access: &ConnectionTestAccess,
) -> Result<ConnectionTestResponse, ConnectionTestError> {
    if airflow_dags::metadata::reference() {
        return test_connection_reference(body, access).await;
    }
    let validated = validate_connection_test_body(&body)?;
    ensure_test_connection_enabled()?;
    let transient_conn_id = transient_conn_id();
    if validated.is_stored() {
        let connection_id = validated.connection_id.clone();
        let stored_team = airflow_conn::connection_team(&connection_id)
            .await
            .map_err(|_| connection_test_internal())?;
        let body_team = validated.team_name.clone().flatten();
        let effective_team = stored_team.filter(|team| !team.is_empty()).or(body_team);
        if !access.allows_team(effective_team.as_deref()) {
            return Err(connection_test_not_found(&connection_id));
        }
        let request = json!({
            "mode": "connection_test",
            "stored": {"connection_id": connection_id, "team_name": effective_team},
            "transient_conn_id": transient_conn_id,
        });
        let response = airflow_dags::metadata::connection_test_hook(request)
            .await
            .map_err(child_error)?;
        if response.get("found").and_then(serde_json::Value::as_bool) == Some(false) {
            return Err(connection_test_not_found(&connection_id));
        }
        return parse_hook_response(&response);
    }
    let request = json!({
        "mode": "connection_test",
        "transient": validated.transient_connection(),
        "transient_conn_id": transient_conn_id,
    });
    let response = airflow_dags::metadata::connection_test_hook(request)
        .await
        .map_err(child_error)?;
    parse_hook_response(&response)
}

async fn test_connection_reference(
    body: serde_json::Value,
    access: &ConnectionTestAccess,
) -> Result<ConnectionTestResponse, ConnectionTestError> {
    let raw = airflow_dags::metadata::connection_test_legacy(body.clone(), false)
        .await
        .map_err(child_error)?;
    match parse_connection_test(&raw)? {
        ChildConnectionTest::Response(response) => Ok(response),
        ChildConnectionTest::Stored {
            connection_id,
            team_name,
        } => {
            let stored_team = airflow_conn::connection_team(&connection_id)
                .await
                .map_err(|_| connection_test_internal())?;
            let effective_team = stored_team.filter(|team| !team.is_empty()).or(team_name);
            if !access.allows_team(effective_team.as_deref()) {
                return Err(connection_test_not_found(&connection_id));
            }
            let raw = airflow_dags::metadata::connection_test_legacy(body, true)
                .await
                .map_err(child_error)?;
            match parse_connection_test(&raw)? {
                ChildConnectionTest::Response(response) => Ok(response),
                ChildConnectionTest::Stored { .. } => Err(connection_test_internal()),
            }
        }
    }
}

fn child_error(error: String) -> ConnectionTestError {
    ConnectionTestError {
        status: 500,
        message: error,
        body: None,
    }
}

fn parse_hook_response(
    value: &serde_json::Value,
) -> Result<ConnectionTestResponse, ConnectionTestError> {
    if value.get("found").and_then(serde_json::Value::as_bool) != Some(true) {
        return Err(connection_test_internal());
    }
    let status = value
        .get("status")
        .and_then(serde_json::Value::as_bool)
        .ok_or_else(connection_test_internal)?;
    let message = value
        .get("message")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(connection_test_internal)?;
    Ok(ConnectionTestResponse {
        status,
        message: message.to_string(),
    })
}

fn ensure_test_connection_enabled() -> Result<(), ConnectionTestError> {
    let value =
        airflow_config::get("core", "test_connection").unwrap_or_else(|| "Disabled".to_string());
    if value.trim().eq_ignore_ascii_case("enabled") {
        Ok(())
    } else {
        Err(ConnectionTestError {
            status: 403,
            message: "Testing connections is disabled in Airflow configuration. Contact your \
                      deployment admin to enable it."
                .to_string(),
            body: None,
        })
    }
}

fn transient_conn_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..8].to_string()
}

const CONNECTION_TEST_BODY_FIELDS: [&str; 10] = [
    "connection_id",
    "conn_type",
    "description",
    "host",
    "login",
    "schema",
    "port",
    "password",
    "extra",
    "team_name",
];

#[derive(Debug)]
struct ValidatedConnectionTest {
    connection_id: String,
    conn_type: Option<Option<String>>,
    description: Option<Option<String>>,
    host: Option<Option<String>>,
    login: Option<Option<String>>,
    schema: Option<Option<String>>,
    port: Option<Option<i64>>,
    password: Option<Option<String>>,
    extra: Option<Option<String>>,
    team_name: Option<Option<String>>,
    fields_set: Vec<&'static str>,
}

impl ValidatedConnectionTest {
    fn is_stored(&self) -> bool {
        self.fields_set
            .iter()
            .all(|field| matches!(*field, "connection_id" | "team_name"))
    }

    /// `ConnectionTestBody.model_dump(by_alias=True)` for `Connection(**data)`.
    fn transient_connection(&self) -> serde_json::Value {
        json!({
            "conn_id": self.connection_id,
            "conn_type": self.conn_type.clone().flatten(),
            "description": self.description.clone().flatten(),
            "host": self.host.clone().flatten(),
            "login": self.login.clone().flatten(),
            "schema": self.schema.clone().flatten(),
            "port": self.port.flatten(),
            "password": self.password.clone().flatten(),
            "extra": self.extra.clone().flatten(),
            "team_name": self.team_name.clone().flatten(),
        })
    }
}

fn validation_message(errors: &[serde_json::Value]) -> String {
    let count = errors.len();
    let header = format!(
        "{count} validation error{} for ConnectionTestBody",
        if count == 1 { "" } else { "s" }
    );
    let lines: Vec<String> = errors
        .iter()
        .map(|error| {
            let location = error
                .get("loc")
                .and_then(serde_json::Value::as_array)
                .map(|parts| {
                    parts
                        .iter()
                        .filter_map(serde_json::Value::as_str)
                        .filter(|part| *part != "body")
                        .collect::<Vec<_>>()
                        .join(".")
                })
                .unwrap_or_default();
            let message = error
                .get("msg")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("Invalid value");
            if location.is_empty() {
                format!("  {message}")
            } else {
                format!("{location}\n  {message}")
            }
        })
        .collect();
    format!("{header}\n{}", lines.join("\n"))
}

fn validation_failure(errors: Vec<serde_json::Value>) -> ConnectionTestError {
    let message = validation_message(&errors);
    ConnectionTestError {
        status: 422,
        message,
        body: Some(json!({"detail": errors})),
    }
}

fn model_validation_failure(message: &str, input: &serde_json::Value) -> ConnectionTestError {
    validation_failure(vec![airflow_dags::api_error::model_error(
        message, input, false,
    )])
}

fn extra_validation_error(message: &str, input: &serde_json::Value) -> serde_json::Value {
    json!({
        "type": "value_error",
        "loc": ["body", "extra"],
        "msg": format!("Value error, {message}"),
        "input": input,
        "ctx": {"error": {}},
    })
}

fn lax_port(value: &serde_json::Value) -> Option<i64> {
    match value {
        serde_json::Value::Bool(flag) => Some(if *flag { 1 } else { 0 }),
        serde_json::Value::Number(number) => number.as_i64().or_else(|| {
            number
                .as_f64()
                .filter(|float| float.is_finite() && float.fract() == 0.0)
                .map(|float| float as i64)
        }),
        serde_json::Value::String(text) => airflow_dags::api_error::normalize_int_text(text)?
            .parse::<i64>()
            .ok(),
        _ => None,
    }
}

fn contains_mask(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::String(text) => text.contains("***"),
        serde_json::Value::Array(items) => items.iter().any(contains_mask),
        serde_json::Value::Object(map) => map.values().any(contains_mask),
        _ => false,
    }
}

fn validate_connection_test_body(
    value: &serde_json::Value,
) -> Result<ValidatedConnectionTest, ConnectionTestError> {
    let Some(map) = value.as_object() else {
        return Err(validation_failure(vec![json!({
            "type": "model_attributes_type",
            "loc": ["body"],
            "msg": "Input should be a valid dictionary or object to extract fields from",
            "input": value,
        })]));
    };
    let mut errors = Vec::new();
    let connection_id = match map.get("connection_id") {
        None => {
            errors.push(airflow_dags::api_error::missing_field("connection_id", map));
            None
        }
        Some(serde_json::Value::String(text)) => {
            if text.chars().count() > 200 {
                errors.push(airflow_dags::api_error::string_too_long(
                    "connection_id",
                    text,
                    200,
                ));
            }
            let valid = !text.is_empty()
                && text.chars().all(|character| {
                    character.is_alphanumeric() || matches!(character, '_' | '.' | '-')
                });
            if !valid {
                errors.push(json!({
                    "type": "string_pattern_mismatch",
                    "loc": ["body", "connection_id"],
                    "msg": r"String should match pattern '^[\w.-]+$'",
                    "input": text,
                    "ctx": {"pattern": r"^[\w.-]+$"},
                }));
            }
            if valid && text.chars().count() <= 200 {
                Some(text.clone())
            } else {
                None
            }
        }
        Some(other) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                "connection_id",
                "Input should be a valid string",
                other,
            ));
            None
        }
    };
    let string_field = |name: &str, errors: &mut Vec<serde_json::Value>| match map.get(name) {
        None => None,
        Some(serde_json::Value::Null) => Some(None),
        Some(serde_json::Value::String(text)) => Some(Some(text.clone())),
        Some(other) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                name,
                "Input should be a valid string",
                other,
            ));
            None
        }
    };
    let conn_type = match map.get("conn_type") {
        None => None,
        Some(serde_json::Value::Null) => Some(None),
        Some(serde_json::Value::String(text)) => Some(Some(text.clone())),
        Some(other) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                "conn_type",
                "Input should be a valid string",
                other,
            ));
            None
        }
    };
    let description = string_field("description", &mut errors);
    let host = string_field("host", &mut errors);
    let login = string_field("login", &mut errors);
    let schema = string_field("schema", &mut errors);
    let port = match map.get("port") {
        None => None,
        Some(serde_json::Value::Null) => Some(None),
        Some(port_value) => match lax_port(port_value) {
            Some(port) => Some(Some(port)),
            None => {
                errors.push(airflow_dags::api_error::int_value_error("port", port_value));
                None
            }
        },
    };
    let password = string_field("password", &mut errors);
    let extra = match map.get("extra") {
        None => None,
        Some(serde_json::Value::Null) => Some(None),
        Some(serde_json::Value::String(text)) if text.is_empty() => Some(Some("{}".to_string())),
        Some(serde_json::Value::String(text)) => {
            match serde_json::from_str::<serde_json::Value>(text) {
                Ok(serde_json::Value::Object(_)) => Some(Some(text.clone())),
                Ok(_) => {
                    errors.push(extra_validation_error(
                        "The `extra` field must be a valid JSON object (e.g., {'key': 'value'})",
                        &serde_json::Value::String(text.clone()),
                    ));
                    None
                }
                Err(_) => {
                    errors.push(extra_validation_error(
                        "The `extra` field must be a valid JSON object (e.g., {'key': 'value'}), \
                         but encountered non-JSON in `extra` field",
                        &serde_json::Value::String(text.clone()),
                    ));
                    None
                }
            }
        }
        Some(other) => {
            errors.push(airflow_dags::api_error::field_error(
                "string_type",
                "extra",
                "Input should be a valid string",
                other,
            ));
            None
        }
    };
    let team_name = string_field("team_name", &mut errors);
    if let Some(Some(name)) = &team_name
        && name.chars().count() > 50
    {
        errors.push(airflow_dags::api_error::string_too_long(
            "team_name",
            name,
            50,
        ));
    }
    errors.extend(airflow_dags::api_error::extra_errors(
        map,
        &CONNECTION_TEST_BODY_FIELDS,
    ));
    if !errors.is_empty() {
        return Err(validation_failure(errors));
    }
    if team_name
        .as_ref()
        .and_then(|value| value.as_ref())
        .is_some()
        && !airflow_config::multi_team()
    {
        return Err(model_validation_failure(
            "team_name cannot be set when multi_team mode is disabled. \
             Please contact your administrator.",
            value,
        ));
    }
    let fields_set: Vec<&'static str> = CONNECTION_TEST_BODY_FIELDS
        .iter()
        .copied()
        .filter(|field| map.contains_key(*field))
        .collect();
    let validated = ValidatedConnectionTest {
        connection_id: connection_id.unwrap_or_default(),
        conn_type,
        description,
        host,
        login,
        schema,
        port,
        password,
        extra,
        team_name,
        fields_set,
    };
    if validated.is_stored() {
        return Ok(validated);
    }
    let required = [
        "conn_type",
        "extra",
        "host",
        "login",
        "password",
        "port",
        "schema",
    ];
    let mut missing: Vec<&str> = required
        .iter()
        .copied()
        .filter(|field| !validated.fields_set.contains(field))
        .collect();
    missing.sort_unstable();
    if !missing.is_empty() {
        return Err(model_validation_failure(
            &format!(
                "Send only `connection_id` to test the stored connection, or every field of the \
                 connection to test (null if unset). Missing: {}.",
                missing.join(", ")
            ),
            value,
        ));
    }
    if validated
        .conn_type
        .as_ref()
        .and_then(|value| value.as_ref())
        .is_none()
    {
        return Err(model_validation_failure(
            "`conn_type` is required to test the connection in the request.",
            value,
        ));
    }
    let password_masked = validated
        .password
        .as_ref()
        .and_then(|value| value.as_deref())
        .is_some_and(|password| password.contains("***"));
    let extra_masked = validated
        .extra
        .as_ref()
        .and_then(|value| value.as_deref())
        .filter(|extra| !extra.is_empty())
        .and_then(|extra| serde_json::from_str::<serde_json::Value>(extra).ok())
        .is_some_and(|extra| contains_mask(&extra));
    if password_masked || extra_masked {
        return Err(model_validation_failure(
            "The connection to test contains masked values (`***`). Send only `connection_id` \
             to test the stored connection, or include the credentials to test.",
            value,
        ));
    }
    Ok(validated)
}

fn parse_connection_test(raw: &str) -> Result<ChildConnectionTest, ConnectionTestError> {
    let value: serde_json::Value =
        serde_json::from_str(raw).map_err(|error| ConnectionTestError {
            status: 500,
            message: format!("connection test child returned invalid JSON: {error}"),
            body: None,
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
            body: error.get("body").cloned(),
        });
    }
    if let Some(stored) = value.get("stored") {
        let connection_id = stored
            .get("connection_id")
            .and_then(serde_json::Value::as_str);
        let team_name = match stored.get("team_name") {
            None | Some(serde_json::Value::Null) => Some(None),
            Some(serde_json::Value::String(name)) => Some(Some(name.clone())),
            Some(_) => None,
        };
        return match (connection_id, team_name) {
            (Some(connection_id), Some(team_name)) => Ok(ChildConnectionTest::Stored {
                connection_id: connection_id.to_string(),
                team_name,
            }),
            _ => Err(ConnectionTestError {
                status: 500,
                message: "connection test child returned an unexpected body".to_string(),
                body: None,
            }),
        };
    }
    serde_json::from_value(value)
        .map(ChildConnectionTest::Response)
        .map_err(|error| ConnectionTestError {
            status: 500,
            message: format!("connection test child returned an unexpected body: {error}"),
            body: None,
        })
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

    #[test]
    fn connection_test_bodies_map_to_the_response_or_the_child_error() {
        let ChildConnectionTest::Response(success) =
            parse_connection_test(r#"{"status":true,"message":"ok"}"#).unwrap()
        else {
            panic!("expected response");
        };
        assert!(success.status);
        assert_eq!(success.message, "ok");

        let ChildConnectionTest::Response(failed) =
            parse_connection_test(r#"{"status":false,"message":"no route"}"#).unwrap()
        else {
            panic!("expected response");
        };
        assert!(!failed.status);

        let ChildConnectionTest::Stored {
            connection_id,
            team_name,
        } = parse_connection_test(
            r#"{"stored":{"connection_id":"stored_conn","team_name":"team_a"}}"#,
        )
        .unwrap()
        else {
            panic!("expected stored classification");
        };
        assert_eq!(connection_id, "stored_conn");
        assert_eq!(team_name.as_deref(), Some("team_a"));
        let ChildConnectionTest::Stored { team_name, .. } =
            parse_connection_test(r#"{"stored":{"connection_id":"c","team_name":null}}"#).unwrap()
        else {
            panic!("expected stored classification");
        };
        assert_eq!(team_name, None);

        let error = parse_connection_test(
            r#"{"error":{"status":403,"message":"Testing connections is disabled"}}"#,
        )
        .unwrap_err();
        assert_eq!(error.status, 403);
        assert_eq!(error.message, "Testing connections is disabled");
        assert_eq!(error.body, None);

        let validation = parse_connection_test(
            r#"{"error":{"status":422,"message":"bad","body":{"detail":[{"type":"missing"}]}}}"#,
        )
        .unwrap_err();
        assert_eq!(validation.status, 422);
        assert_eq!(
            validation.body,
            Some(serde_json::json!({"detail":[{"type":"missing"}]}))
        );

        assert_eq!(parse_connection_test("not json").unwrap_err().status, 500);
        assert_eq!(parse_connection_test("{}").unwrap_err().status, 500);
    }

    #[test]
    fn connection_test_access_checks_readability_and_team_scope() {
        let admin = ConnectionTestAccess {
            can_read: true,
            team_scope: None,
        };
        assert!(admin.allows_team(Some("team_b")));
        let team_a_op = ConnectionTestAccess {
            can_read: true,
            team_scope: Some(vec!["team_a".to_string()]),
        };
        assert!(team_a_op.allows_team(Some("team_a")));
        assert!(team_a_op.allows_team(None));
        assert!(team_a_op.allows_team(Some("")));
        assert!(!team_a_op.allows_team(Some("team_b")));
        let no_read = ConnectionTestAccess {
            can_read: false,
            team_scope: None,
        };
        assert!(!no_read.allows_team(Some("team_a")));
        assert!(!no_read.allows_team(None));
    }

    fn connection_test_error(value: serde_json::Value) -> ConnectionTestError {
        validate_connection_test_body(&value).expect_err("body must be rejected")
    }

    fn error_detail(error: &ConnectionTestError) -> Vec<serde_json::Value> {
        error.body.as_ref().expect("validation body")["detail"]
            .as_array()
            .expect("detail array")
            .clone()
    }

    fn complete_test_body() -> serde_json::Value {
        json!({
            "connection_id": "new_conn",
            "conn_type": "fs",
            "description": null,
            "host": null,
            "login": null,
            "schema": null,
            "port": null,
            "password": null,
            "extra": "{\"path\":\"/\"}"
        })
    }

    #[test]
    fn connection_test_validation_matches_the_pydantic_errors() {
        let empty = connection_test_error(json!({}));
        assert_eq!(empty.status, 422);
        assert_eq!(
            error_detail(&empty),
            vec![json!({"type": "missing", "loc": ["body", "connection_id"],
                        "msg": "Field required", "input": {}})]
        );

        let stored = validate_connection_test_body(&json!({"connection_id": "stored_global"}))
            .expect("stored body");
        assert!(stored.is_stored());

        let bad_id = connection_test_error(json!({"connection_id": "bad id"}));
        assert_eq!(
            error_detail(&bad_id)[0],
            json!({"type": "string_pattern_mismatch", "loc": ["body", "connection_id"],
                   "msg": r"String should match pattern '^[\w.-]+$'", "input": "bad id",
                   "ctx": {"pattern": r"^[\w.-]+$"}})
        );

        let partial =
            connection_test_error(json!({"connection_id": "new_conn", "conn_type": "fs"}));
        assert_eq!(
            error_detail(&partial)[0]["msg"],
            "Value error, Send only `connection_id` to test the stored connection, or every field of the connection to test (null if unset). Missing: extra, host, login, password, port, schema."
        );
        assert_eq!(error_detail(&partial)[0]["loc"], json!(["body"]));

        let null_conn_type = connection_test_error(json!({
            "connection_id": "new_conn", "conn_type": null, "host": null, "login": null,
            "schema": null, "port": null, "password": null, "extra": null
        }));
        assert_eq!(
            error_detail(&null_conn_type)[0]["msg"],
            "Value error, `conn_type` is required to test the connection in the request."
        );

        let masked = connection_test_error(json!({
            "connection_id": "new_conn", "conn_type": "fs", "host": null, "login": null,
            "schema": null, "port": null, "password": "***", "extra": null
        }));
        assert_eq!(
            error_detail(&masked)[0]["msg"],
            "Value error, The connection to test contains masked values (`***`). Send only `connection_id` to test the stored connection, or include the credentials to test."
        );

        let masked_extra = connection_test_error(json!({
            "connection_id": "new_conn", "conn_type": "fs", "host": null, "login": null,
            "schema": null, "port": null, "password": "pw",
            "extra": "{\"auth\":{\"token\":\"***\"}}"
        }));
        assert_eq!(error_detail(&masked_extra)[0]["type"], "value_error");

        let mut mixed = complete_test_body();
        mixed["port"] = json!("x");
        mixed["extra"] = json!("not-json");
        mixed["zzz"] = json!(1);
        let errors = error_detail(&connection_test_error(mixed));
        assert_eq!(errors.len(), 3);
        assert_eq!(errors[0]["type"], "int_parsing");
        assert_eq!(errors[1]["type"], "value_error");
        assert_eq!(errors[2]["type"], "extra_forbidden");
        assert_eq!(errors[2]["loc"], json!(["body", "zzz"]));

        let mut empty_extra = complete_test_body();
        empty_extra["extra"] = json!("");
        let valid = validate_connection_test_body(&empty_extra).expect("empty extra");
        assert_eq!(valid.transient_connection()["extra"], "{}");
        assert_eq!(valid.transient_connection()["conn_id"], "new_conn");
    }

    #[test]
    fn connection_test_rejects_team_name_outside_multi_team() {
        let body = json!({"connection_id": "stored_global", "team_name": "team_ghost"});
        if airflow_config::multi_team() {
            assert!(validate_connection_test_body(&body).is_ok());
        } else {
            let error = connection_test_error(body);
            assert_eq!(error.status, 422);
            assert_eq!(
                error_detail(&error)[0]["msg"],
                "Value error, team_name cannot be set when multi_team mode is disabled. Please contact your administrator."
            );
        }
    }
}
