//! Native `/ui/assets` reads and the manual asset-event write.
//!
//! Sources (Apache Airflow 3.4.0):
//! - `airflow-core/src/airflow/api_fastapi/core_api/routes/ui/assets.py:53-128` (`GET /assets`
//!   with `group`, `has_events` and `last_asset_event_timestamp_range`, and the last-event default
//!   sort);
//! - `.../routes/public/assets.py:391-433` (`POST /assets/events`);
//! - `airflow-core/src/airflow/assets/manager.py:218-455` (`register_asset_change` for API events,
//!   including the Dag queue).
//!
//! `airflow-assets` owns the SQL and the wire types; this module maps query errors and converts
//! the serialized collection into the DTO both UI builds share.

use std::collections::HashSet;

use airflow_assets::{CreateEventError, QueryError};
use airflow_ui_api::dto::assets::{
    AssetCollection, AssetEventResponse, AssetPartitionCollection, AssetResponse,
    CreateAssetEventBody,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::error::ApiError;

/// `GET /api/v2/assets/{asset_id}` (`routes/public/assets.py:610-616`).
///
/// `readable_dags` narrows the nested Dag and task references.
pub async fn asset(
    asset_id: i32,
    readable_dags: Option<&HashSet<String>>,
) -> Result<AssetResponse, ApiError> {
    let pool = airflow_db::pool().await.ok_or_else(db_unavailable)?;
    let found = airflow_assets::asset(pool, asset_id, readable_dags)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?;
    match found {
        Some(asset) => convert(asset),
        None => Err(ApiError::Response {
            status: 404,
            message: format!("The Asset with ID: `{asset_id}` was not found"),
        }),
    }
}

/// `GET /api/v2/assets/events?asset_id=…` (`routes/public/assets.py:294-388`): the asset detail's
/// events tab reuses the Dag panel's read, which already ports this route's filters.
pub async fn asset_events(
    query: &str,
    readable_dags: Option<&HashSet<String>>,
) -> Result<String, ApiError> {
    super::detail::dag_asset_events(query, readable_dags).await
}

/// `GET /ui/assets/{asset_id}/partitions`: the BFF carries `asset_id` in the query string.
pub async fn asset_partitions(
    query: &str,
    readable_dags: Option<&HashSet<String>>,
) -> Result<AssetPartitionCollection, ApiError> {
    let params = airflow_assets::partitions::parse(query).map_err(query_error)?;
    let pool = airflow_db::pool().await.ok_or_else(db_unavailable)?;
    let collection = airflow_assets::partitions::partitions(pool, &params, readable_dags)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?;
    let Some(collection) = collection else {
        return Err(ApiError::Response {
            status: 404,
            message: format!("The Asset with ID: `{}` was not found", params.asset_id),
        });
    };
    convert(collection)
}

/// `GET /ui/assets` with the reference filters and ordering.
///
/// `readable_dags` narrows the `dag_ids` filter and the nested Dag and task references.
pub async fn assets(
    query: &str,
    readable_dags: Option<&HashSet<String>>,
) -> Result<AssetCollection, ApiError> {
    let mut params = airflow_assets::parse_ui_asset_params(query).map_err(query_error)?;
    params.keep_readable_dag_ids(readable_dags);
    let pool = airflow_db::pool().await.ok_or_else(db_unavailable)?;
    let collection = airflow_assets::assets(pool, &params, readable_dags)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?;
    convert(collection)
}

/// The REST `CreateAssetEventsBody` with its optional `access_control` (`datamodels/assets.py:257-272`).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestCreateAssetEventBody {
    pub asset_id: i32,
    #[serde(default)]
    pub partition_key: Option<String>,
    #[serde(default)]
    pub extra: Map<String, Value>,
    #[serde(default)]
    pub access_control: Option<AssetEventAccessControl>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AssetEventAccessControl {
    #[serde(default)]
    pub consumer_teams: Option<Vec<String>>,
    #[serde(default = "allow_global_default")]
    pub allow_global: bool,
}

fn allow_global_default() -> bool {
    true
}

/// `POST /api/v2/assets/events` as the create-event dialog calls it.
pub async fn create_asset_event(
    body: &CreateAssetEventBody,
) -> Result<AssetEventResponse, ApiError> {
    let rest = RestCreateAssetEventBody {
        asset_id: body.asset_id,
        partition_key: body.partition_key.clone(),
        extra: body.extra.clone(),
        access_control: None,
    };
    let mut response = create_asset_event_rest(&rest, None).await?;
    // The Rust UI DTO keeps its pre-multi-team response for non-multi-team deployments.
    response.uri = None;
    response.name = None;
    response.group = None;
    Ok(response)
}

/// The REST route's create with the caller's team filtering under multi-team.
pub async fn create_asset_event_rest(
    body: &RestCreateAssetEventBody,
    teams: Option<airflow_assets::CreateEventTeams>,
) -> Result<AssetEventResponse, ApiError> {
    if let Some(partition_key) = &body.partition_key {
        validate_partition_key(partition_key)?;
    }
    let mut extra = body.extra.clone();
    extra.insert("from_rest_api".to_string(), Value::Bool(true));
    let extra = Value::Object(extra);
    let pool = airflow_db::pool().await.ok_or_else(db_unavailable)?;
    let created = airflow_assets::create_asset_event(
        pool,
        body.asset_id,
        &extra,
        body.partition_key.as_deref(),
        teams.as_ref(),
    )
    .await
    .map_err(|error| match error {
        CreateEventError::Db(error) => ApiError::Internal(error.to_string()),
        CreateEventError::PartitionedUnsupported => ApiError::Response {
            status: 400,
            message: "Materializing a partition key into a Dag with a partitioned timetable is not supported"
                .to_string(),
        },
    })?;
    let Some(created) = created else {
        return Err(ApiError::Response {
            status: 404,
            message: format!("Asset with ID: `{}` was not found", body.asset_id),
        });
    };
    Ok(AssetEventResponse {
        id: created.id,
        asset_id: created.asset_id,
        uri: Some(created.uri),
        name: Some(created.name),
        group: Some(created.group),
        extra: Some(created.extra),
        source_task_id: None,
        source_dag_id: None,
        source_run_id: None,
        source_map_index: -1,
        source_task_instance_id: None,
        source_region_id: None,
        source_region_index: None,
        created_dagruns: Vec::new(),
        timestamp: created.timestamp,
        partition_key: created.partition_key,
    })
}

/// The Dag a materialization request triggers (`routes/public/assets.py:451-470`): exactly one
/// producer, otherwise 404/409. A producer the caller cannot read answers a plain 403: the
/// reference names the Dag there.
pub async fn materializing_dag(
    asset_id: i32,
    readable_dags: Option<&HashSet<String>>,
) -> Result<String, ApiError> {
    let dag_ids = airflow_dags::dags_write::materializing_dags(asset_id)
        .await
        .map_err(write_error)?;
    if let Some(readable) = readable_dags
        && !dag_ids.iter().all(|dag_id| readable.contains(dag_id))
    {
        return Err(ApiError::Response {
            status: 403,
            message: "Forbidden".to_string(),
        });
    }
    match dag_ids.as_slice() {
        [] => Err(ApiError::Response {
            status: 404,
            message: format!("No Dag materializes asset with ID: {asset_id}"),
        }),
        [dag_id] => Ok(dag_id.clone()),
        _ => Err(ApiError::Response {
            status: 409,
            message: format!("More than one Dag materializes asset with ID: {asset_id}"),
        }),
    }
}

/// `POST /api/v2/assets/{asset_id}/materialize` with the run body the dialog sends.
pub async fn materialize(
    dag_id: &str,
    body: &[u8],
    user_id: Option<&str>,
) -> Result<String, ApiError> {
    airflow_dags::create_dag_run(
        dag_id,
        body,
        airflow_dags::TriggeredBy::RestApi,
        airflow_dags::RunKind::AssetMaterialization,
        user_id,
    )
    .await
    .map_err(write_error)
}

/// `CreateAssetEventsBody.partition_key`: `StringConstraints(pattern=r"\S", max_length=ID_LEN)`.
fn validate_partition_key(value: &str) -> Result<(), ApiError> {
    if value.chars().count() > 250 {
        return Err(ApiError::Invalid {
            field: "partition_key".to_string(),
            input: value.to_string(),
            message: "String should have at most 250 characters".to_string(),
            kind: "string_too_long",
        });
    }
    if !value.chars().any(|ch| !ch.is_whitespace()) {
        return Err(ApiError::Invalid {
            field: "partition_key".to_string(),
            input: value.to_string(),
            message: r"String should match pattern '\S'".to_string(),
            kind: "string_pattern_mismatch",
        });
    }
    Ok(())
}

fn query_error(error: QueryError) -> ApiError {
    match error {
        QueryError::Invalid {
            field,
            input,
            message,
            kind,
            ..
        } => ApiError::Invalid {
            field: field.to_string(),
            input,
            message,
            kind,
        },
        other => ApiError::Response {
            status: other.status(),
            message: detail_message(&other.body()),
        },
    }
}

fn write_error(error: airflow_dags::ApiError) -> ApiError {
    match error {
        airflow_dags::ApiError::Internal(message) => ApiError::Internal(message),
        other => ApiError::Response {
            status: other.status(),
            message: detail_message(&other.body()),
        },
    }
}

fn detail_message(body: &str) -> String {
    match serde_json::from_str::<serde_json::Value>(body) {
        Ok(value) => match value.get("detail") {
            Some(serde_json::Value::String(message)) => message.clone(),
            Some(detail) => detail.to_string(),
            None => body.to_string(),
        },
        Err(_) => body.to_string(),
    }
}

fn db_unavailable() -> ApiError {
    ApiError::Internal("database unavailable".to_string())
}

/// `GET /assets/{asset_id}/state-store`: the tab's page of entries.
///
/// The writer is dropped when its Dag is not in `readable_dags`; the reference returns it.
pub async fn asset_state_store(
    query: &str,
    readable_dags: Option<&HashSet<String>>,
) -> Result<String, ApiError> {
    use airflow_assets::state_store;

    let asset_id = state_store_asset_id(query)?;
    let (limit, offset) = state_store::page(query).map_err(state_store_error)?;
    let pool = state_store::db().await.map_err(|_| db_unavailable())?;
    if !state_store::asset_exists(pool, asset_id)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?
    {
        return Err(ApiError::Response {
            status: 404,
            message: format!("Asset with id {asset_id} not found"),
        });
    }
    let mut collection = state_store::list(pool, asset_id, limit, offset)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?;
    if let Some(readable) = readable_dags {
        for entry in &mut collection.asset_state_store {
            entry.last_updated_by.take_if(|writer| {
                writer
                    .dag_id
                    .as_ref()
                    .is_some_and(|dag_id| !readable.contains(dag_id))
            });
        }
    }
    Ok(collection.to_json())
}

/// `PUT /assets/{asset_id}/state-store/{key}`: create or overwrite one entry.
pub async fn set_asset_state_store(query: &str, bytes: &[u8]) -> Result<(), ApiError> {
    use airflow_assets::state_store;

    let asset_id = state_store_asset_id(query)?;
    let key = state_store_key(query)?;
    let value = state_store::put_body(bytes).map_err(state_store_error)?;
    let pool = state_store::db().await.map_err(|_| db_unavailable())?;
    require_asset(pool, asset_id).await?;
    state_store::put(pool, asset_id, &key, &value)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))
}

/// `DELETE /assets/{asset_id}/state-store/{key}`: one entry, no-op when it does not exist.
pub async fn delete_asset_state_store(query: &str) -> Result<(), ApiError> {
    use airflow_assets::state_store;

    let asset_id = state_store_asset_id(query)?;
    let key = state_store_key(query)?;
    let pool = state_store::db().await.map_err(|_| db_unavailable())?;
    require_asset(pool, asset_id).await?;
    state_store::delete_key(pool, asset_id, &key)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))
}

/// `DELETE /assets/{asset_id}/state-store`: every entry of the asset.
pub async fn clear_asset_state_store(query: &str) -> Result<(), ApiError> {
    use airflow_assets::state_store;

    let asset_id = state_store_asset_id(query)?;
    let pool = state_store::db().await.map_err(|_| db_unavailable())?;
    require_asset(pool, asset_id).await?;
    state_store::clear(pool, asset_id)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))
}

async fn require_asset(pool: &sqlx::PgPool, asset_id: i32) -> Result<(), ApiError> {
    if airflow_assets::state_store::asset_exists(pool, asset_id)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?
    {
        return Ok(());
    }
    Err(ApiError::Response {
        status: 404,
        message: format!("Asset with id {asset_id} not found"),
    })
}

/// The BFF namespace carries the path parameters as query keys, so the native read parses them
/// with the same pydantic bodies the REST route answers for a non-integer path segment.
fn state_store_asset_id(query: &str) -> Result<i32, ApiError> {
    let raw = last_query_value(query, "asset_id").unwrap_or_default();
    raw.parse::<i32>()
        .map_err(|_| state_store_error(airflow_assets::state_store::Error::path_int(&raw)))
}

fn state_store_key(query: &str) -> Result<String, ApiError> {
    last_query_value(query, "key")
        .ok_or_else(|| ApiError::BadRequest("the asset state store key is required".to_string()))
}

fn last_query_value(query: &str, name: &str) -> Option<String> {
    let mut found = None;
    for (key, value) in form_urlencoded::parse(query.as_bytes()) {
        if key.as_ref() == name {
            found = Some(value.into_owned());
        }
    }
    found
}

fn state_store_error(error: airflow_assets::state_store::Error) -> ApiError {
    ApiError::Response {
        status: error.status(),
        message: detail_message(&error.body()),
    }
}

fn convert<T, U>(value: U) -> Result<T, ApiError>
where
    T: DeserializeOwned,
    U: Serialize,
{
    serde_json::to_value(value)
        .and_then(serde_json::from_value)
        .map_err(|error| ApiError::Internal(error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partition_keys_use_the_body_constraints() {
        assert!(validate_partition_key("2026-01-01").is_ok());
        assert!(validate_partition_key("  a  ").is_ok());
        let err = validate_partition_key("   ").expect_err("blank");
        assert_eq!(err.status(), 422);
        assert!(err.body().contains(r"String should match pattern '\\S'"));
        let err = validate_partition_key(&"a".repeat(251)).expect_err("long");
        assert_eq!(err.status(), 422);
        assert!(err.body().contains("at most 250 characters"));
    }

    #[test]
    fn query_errors_keep_their_status_and_detail() {
        let error =
            query_error(airflow_assets::parse_ui_asset_params("order_by=host").unwrap_err());
        assert_eq!(error.status(), 400);
        assert_eq!(
            error.body(),
            r#"{"detail":"Ordering with 'host' is disallowed or the attribute does not exist on the model"}"#
        );
        let error = query_error(airflow_assets::parse_ui_asset_params("limit=-1").unwrap_err());
        assert_eq!(error.status(), 422);
        let error = query_error(
            airflow_assets::partitions::parse("asset_id=1&order_by=-host").unwrap_err(),
        );
        assert_eq!(error.status(), 400);
        assert_eq!(
            error.body(),
            r#"{"detail":"Ordering with '-host' is disallowed or the attribute does not exist on the model"}"#
        );
    }
}
