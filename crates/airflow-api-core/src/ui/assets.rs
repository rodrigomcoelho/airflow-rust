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

use airflow_assets::{CreateEventError, QueryError};
use airflow_ui_api::dto::assets::{AssetCollection, AssetEventResponse, CreateAssetEventBody};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::ApiError;

/// `GET /ui/assets` with the reference filters and ordering.
pub async fn assets(query: &str) -> Result<AssetCollection, ApiError> {
    let params = airflow_assets::parse_ui_asset_params(query).map_err(query_error)?;
    let pool = airflow_db::pool().await.ok_or_else(db_unavailable)?;
    let collection = airflow_assets::assets(pool, &params)
        .await
        .map_err(|error| ApiError::Internal(error.to_string()))?;
    convert(collection)
}

/// `POST /api/v2/assets/events` as the create-event dialog calls it.
pub async fn create_asset_event(
    body: &CreateAssetEventBody,
) -> Result<AssetEventResponse, ApiError> {
    if let Some(partition_key) = &body.partition_key {
        validate_partition_key(partition_key)?;
    }
    let extra = body.stored_extra();
    let pool = airflow_db::pool().await.ok_or_else(db_unavailable)?;
    let created = airflow_assets::create_asset_event(
        pool,
        body.asset_id,
        &extra,
        body.partition_key.as_deref(),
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
        uri: None,
        name: None,
        group: None,
        extra: Some(created.extra),
        source_task_id: None,
        source_dag_id: None,
        source_run_id: None,
        source_map_index: -1,
        source_task_instance_id: None,
        created_dagruns: Vec::new(),
        timestamp: created.timestamp,
        partition_key: created.partition_key,
    })
}

/// The Dag a materialization request triggers (`routes/public/assets.py:451-470`): exactly one
/// producer, otherwise 404/409.
pub async fn materializing_dag(asset_id: i32) -> Result<String, ApiError> {
    let dag_ids = airflow_dags::dags_write::materializing_dags(asset_id)
        .await
        .map_err(write_error)?;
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
    }
}
