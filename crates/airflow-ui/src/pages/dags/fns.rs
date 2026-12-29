//! `/ui/api/dags*`: the Dags list BFF.
//!
//! Reads call `airflow-api-core::ui::dags`, the same in-process code the REST front door uses for
//! `/ui/dags` (ADR-118). Writes reuse the domain functions behind `/api/v2/dags` so the browser
//! never reaches the Python fallback.
//!
//! Sources: `api_fastapi/core_api/routes/ui/dags.py` (list/folders/timetable types/counts),
//! `routes/public/dags.py:305-560` (patch/favorite/delete),
//! `routes/public/dag_parsing.py:29-44` (reparse) and
//! `routes/public/dag_run.py:768-880` (trigger).

use dioxus::prelude::*;
use serde::{Deserialize, Serialize};

use airflow_ui_api::dto::dags::{
    DagFolderCollection, DagRecentTaskStateCountsCollection, DagRunStateCountsCollection,
    DagTimetableTypeCollection, UiDagCollection,
};

#[cfg(feature = "server")]
use crate::data::auth;
#[cfg(feature = "server")]
use crate::data::auth::server_error;
#[cfg(feature = "server")]
use airflow_fab::authorize::{Entity, authorize_dag};

/// `DAGTagCollectionResponse` (`datamodels/dags.py`): tag names and total for the Tags editor.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DagTagNames {
    pub tags: Vec<String>,
    pub total_entries: i64,
}

/// `DAGPatchBody` (`datamodels/dags.py:164-181`): exactly one of the two fields.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DagPatchBody {
    #[serde(default)]
    pub is_paused: Option<bool>,
    #[serde(default)]
    pub scheduling_state: Option<String>,
}

/// `GET /ui/dags` with the page's query string.
#[get("/ui/api/dags?query")]
pub async fn dags(query: Option<String>) -> Result<UiDagCollection, ServerFnError> {
    let readable = auth::require_dag_access("GET", None, &[airflow_fab::authorize::Entity::None, airflow_fab::authorize::Entity::Run, airflow_fab::authorize::Entity::HitlDetail, airflow_fab::authorize::Entity::TaskInstance]).await?.readable_dags();
    let claims = auth::claims().await?;
    let Some(pool) = airflow_db::pool().await else {
        return Err(server_error(500, "Internal Server Error"));
    };
    let collection = airflow_api_core::ui::dags::list(
        pool,
        query.as_deref().unwrap_or_default(),
        claims.sub.as_deref(),
        readable.as_ref(),
        None,
    )
    .await
    .map_err(api_error)?;
    Ok(collection)
}

/// `GET /ui/dags/folders`.
#[get("/ui/api/dags/folders")]
pub async fn dag_folders() -> Result<DagFolderCollection, ServerFnError> {
    let readable = auth::require_dag_access("GET", None, &[]).await?.readable_dags();
    let Some(pool) = airflow_db::pool().await else {
        return Err(server_error(500, "Internal Server Error"));
    };
    let folders = airflow_api_core::ui::dags::folders(pool, readable.as_ref())
        .await
        .map_err(api_error)?;
    Ok(folders)
}

/// `GET /ui/dags/timetable_types` (offset/limit/timetable_type_prefix_pattern).
#[get("/ui/api/dags/timetable_types?query")]
pub async fn dag_timetable_types(
    query: Option<String>,
) -> Result<DagTimetableTypeCollection, ServerFnError> {
    let readable = auth::require_dag_access("GET", None, &[]).await?.readable_dags();
    let Some(pool) = airflow_db::pool().await else {
        return Err(server_error(500, "Internal Server Error"));
    };
    let types = airflow_api_core::ui::dags::timetable_types(
        pool,
        query.as_deref().unwrap_or_default(),
        readable.as_ref(),
    )
    .await
    .map_err(api_error)?;
    Ok(types)
}

/// `GET /ui/dags/run_state_counts`; `query` carries the repeated `dag_ids`.
#[get("/ui/api/dags/run_state_counts?query")]
pub async fn dag_run_state_counts(
    query: Option<String>,
) -> Result<DagRunStateCountsCollection, ServerFnError> {
    let readable = auth::require_dag_access("GET", None, &[airflow_fab::authorize::Entity::Run]).await?.readable_dags();
    let Some(pool) = airflow_db::pool().await else {
        return Err(server_error(500, "Internal Server Error"));
    };
    let counts = airflow_api_core::ui::dags::run_state_counts(
        pool,
        query.as_deref().unwrap_or_default(),
        readable.as_ref(),
    )
    .await
    .map_err(api_error)?;
    Ok(counts)
}

/// `GET /ui/dags/recent_task_instance_state_counts`; `query` carries the repeated `dag_run_ids`.
#[get("/ui/api/dags/recent_task_state_counts?query")]
pub async fn dag_recent_task_state_counts(
    query: Option<String>,
) -> Result<DagRecentTaskStateCountsCollection, ServerFnError> {
    let readable = auth::require_dag_access("GET", None, &[airflow_fab::authorize::Entity::TaskInstance]).await?.readable_dags();
    let Some(pool) = airflow_db::pool().await else {
        return Err(server_error(500, "Internal Server Error"));
    };
    let counts = airflow_api_core::ui::dags::recent_task_state_counts(
        pool,
        query.as_deref().unwrap_or_default(),
        readable.as_ref(),
    )
    .await
    .map_err(api_error)?;
    Ok(counts)
}

/// `GET /ui/dags/tags?query` native tag options for the Tags filter: the same
/// `GET /api/v2/dagTags` filters/order/pagination, scoped to the caller's readable Dags.
#[get("/ui/api/dags/tags?query")]
pub async fn dag_tags(query: Option<String>) -> Result<DagTagNames, ServerFnError> {
    let readable = auth::require_dag_access("GET", None, &[]).await?.readable_dags();
    let tags = airflow_dags::dag_tags_query(query.as_deref().unwrap_or_default(), readable.as_ref())
        .await
        .map_err(dag_error)?;
    Ok(DagTagNames {
        tags: tags.tags,
        total_entries: tags.total_entries,
    })
}

/// `PATCH /api/v2/dags/{dag_id}` (`routes/public/dags.py:315-363`).
#[patch("/ui/api/dags?dag_id")]
pub async fn patch_dag(
    dag_id: String,
    body: DagPatchBody,
) -> Result<serde_json::Value, ServerFnError> {
    auth::require_same_origin()?;
    auth::require_dag_access("PUT", Some(&dag_id), &[]).await?;
    let bytes =
        serde_json::to_vec(&body).map_err(|_| server_error(500, "Internal Server Error"))?;
    let dag = airflow_dags::patch_dag(&dag_id, &bytes, None)
        .await
        .map_err(dag_error)?;
    value(&dag)
}

/// `POST /api/v2/dags/{dag_id}/favorite`.
#[post("/ui/api/dags/favorite?dag_id")]
pub async fn favorite_dag(dag_id: String) -> Result<(), ServerFnError> {
    auth::require_same_origin()?;
    auth::require_dag_access("GET", Some(&dag_id), &[]).await?;
    let claims = auth::claims().await?;
    set_favorite(&dag_id, claims.sub.as_deref(), true).await
}

/// `POST /api/v2/dags/{dag_id}/unfavorite`.
#[post("/ui/api/dags/unfavorite?dag_id")]
pub async fn unfavorite_dag(dag_id: String) -> Result<(), ServerFnError> {
    auth::require_same_origin()?;
    auth::require_dag_access("GET", Some(&dag_id), &[]).await?;
    let claims = auth::claims().await?;
    set_favorite(&dag_id, claims.sub.as_deref(), false).await
}

/// `POST /api/v2/dags/{dag_id}/dagRuns` (`routes/public/dag_run.py:768-880`), from the UI.
#[post("/ui/api/dags/dag_runs?dag_id")]
pub async fn trigger_dag(
    dag_id: String,
    body: serde_json::Value,
) -> Result<serde_json::Value, ServerFnError> {
    auth::require_same_origin()?;
    auth::require_dag_access("POST", Some(&dag_id), &[Entity::Run]).await?;
    let claims = auth::claims().await?;
    let bytes =
        serde_json::to_vec(&body).map_err(|_| server_error(500, "Internal Server Error"))?;
    let run = airflow_dags::create_dag_run(
        &dag_id,
        &bytes,
        airflow_dags::TriggeredBy::Ui,
        airflow_dags::RunKind::Manual,
        claims.sub.as_deref(),
    )
    .await
    .map_err(dag_error)?;
    value(&run)
}

/// `DELETE /api/v2/dags/{dag_id}` (`routes/public/dags.py:524-552`).
#[delete("/ui/api/dags?dag_id")]
pub async fn delete_dag(dag_id: String) -> Result<(), ServerFnError> {
    auth::require_same_origin()?;
    auth::require_dag_access("DELETE", Some(&dag_id), &[]).await?;
    airflow_dags::delete_dag(&dag_id)
        .await
        .map_err(|error| match error {
            airflow_dags::DeleteDagError::NotFound => {
                server_error(404, format!("Dag with id: {dag_id} was not found"))
            }
            airflow_dags::DeleteDagError::RunningTaskInstances => server_error(
                409,
                format!("Task instances of dag with id: '{dag_id}' are still running"),
            ),
            airflow_dags::DeleteDagError::Database(error) => server_error(500, error),
        })
}

/// `PUT /api/v2/parseDagFile/{file_token}` for the header's reparse action.
///
/// `requires_access_dag_from_file_token` (`core_api/security.py:231-290`): the Dags of the signed
/// file decide, never a Dag id from the request.
#[post("/ui/api/dags/parse?file_token")]
pub async fn parse_dag(file_token: String) -> Result<(), ServerFnError> {
    auth::require_same_origin()?;
    let permissions = auth::permissions().await?;
    let Some(secret) = airflow_config::secret("api", "secret_key") else {
        return Err(server_error(500, "Internal Server Error"));
    };
    let Some(payload) = airflow_dags::parse::decode(&secret, &file_token) else {
        return Err(server_error(404, "File not found"));
    };
    let Some(pool) = airflow_db::pool().await else {
        return Err(server_error(500, "Internal Server Error"));
    };
    let internal = |_| server_error(500, "Internal Server Error");
    let dag_ids = airflow_dags::parse::dag_ids(pool, &payload)
        .await
        .map_err(internal)?;
    if dag_ids.is_empty() {
        if !permissions.has("can_read", "All Reparses") {
            return Err(server_error(
                403,
                "You do not have permission to reparse files with no registered Dag",
            ));
        }
        if !airflow_dags::parse::has_import_error(pool, &payload)
            .await
            .map_err(internal)?
        {
            return Err(server_error(404, "File not found"));
        }
    } else if !dag_ids
        .iter()
        .all(|dag_id| authorize_dag(&permissions, "PUT", Some(dag_id), Entity::None))
    {
        return Err(server_error(403, "Forbidden"));
    }
    airflow_dags::parse::insert(pool, &payload)
        .await
        .map_err(|_| server_error(500, "Internal Server Error"))?;
    Ok(())
}

#[cfg(feature = "server")]
async fn set_favorite(
    dag_id: &str,
    user_id: Option<&str>,
    favorite: bool,
) -> Result<(), ServerFnError> {
    let Some(user_id) = user_id else {
        return Err(server_error(401, "Not authenticated"));
    };
    airflow_dags::set_favorite(dag_id, user_id, favorite)
        .await
        .map_err(|error| {
            let status = error.status();
            let message = match error {
                airflow_dags::FavoriteError::NotFound => {
                    format!("Dag with id '{dag_id}' not found")
                }
                airflow_dags::FavoriteError::AlreadyFavorite => {
                    "Dag is already marked as favorite".to_string()
                }
                airflow_dags::FavoriteError::NotFavorite => {
                    "Dag is not marked as favorite".to_string()
                }
                airflow_dags::FavoriteError::Database => "Internal Server Error".to_string(),
            };
            server_error(status, message)
        })
}

#[cfg(feature = "server")]
fn value(raw: &str) -> Result<serde_json::Value, ServerFnError> {
    serde_json::from_str(raw).map_err(|_| server_error(500, "Internal Server Error"))
}

#[cfg(feature = "server")]
fn api_error(error: airflow_api_core::ApiError) -> ServerFnError {
    use airflow_api_core::ApiError;
    let status = error.status();
    let message = match &error {
        ApiError::Internal(_) => "Internal Server Error".to_string(),
        ApiError::BadRequest(message) | ApiError::Unsupported(message) => message.clone(),
        ApiError::Invalid { .. } => error.to_string(),
        ApiError::Response { message, .. } => message.clone(),
    };
    server_error(status, message)
}

#[cfg(feature = "server")]
fn dag_error(error: airflow_dags::ApiError) -> ServerFnError {
    use airflow_dags::ApiError;
    let status = error.status();
    let message = match &error {
        ApiError::BadRequest(message) | ApiError::NotFound(message) => message.clone(),
        ApiError::NotFoundValue(value)
        | ApiError::Unprocessable(value)
        | ApiError::Conflict(value) => value.to_string(),
        ApiError::UnsupportedMedia(message) | ApiError::Internal(message) => message.clone(),
        ApiError::NotPorted(message) => message.clone(),
    };
    server_error(status, message)
}
