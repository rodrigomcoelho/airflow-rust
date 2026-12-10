//! `/ui/api/{dag_runs,task_instances}` server functions for the two global list pages.
//!
//! RT-03/RT-04 port the React pages' data paths (`pages/DagRuns/DagRuns.tsx`,
//! `pages/TaskInstances/TaskInstances.tsx`) without the Python fallback (ADR-118): reads and
//! writes call [`airflow_api_core::ui::runs`] in process, which composes the proven domain code in
//! `airflow-dags`.
//!
//! Authorization mirrors the REST routes:
//! - both lists need the global `DAGs` read or any per-Dag read; the native query is scoped to
//!   the readable Dag ids when the caller has no global grant (`security.py:213-215`);
//! - Dag Run writes need `can_edit`/`can_delete` on `DAG Runs` for the row's Dag;
//! - Task Instance writes additionally need the `Task Instances` resource.
//!
//! Mutations run the same-origin CSRF check as the pool writes (ADR-119).

#[cfg(feature = "server")]
use std::collections::HashSet;

use dioxus::prelude::*;

use airflow_ui_api::dto::runs::{
    BulkResponse, DagRunBulkRequest, DagRunClearRequest, DagRunClearResponse, DagRunCollection,
    DagRunPatchRequest, DagRunResponse, TaskInstanceBulkRequest, TaskInstanceClearRequest,
    TaskInstanceClearResponse, TaskInstanceCollection, TaskInstancePatchRequest,
};

#[cfg(feature = "server")]
use crate::data::auth;
#[cfg(feature = "server")]
use crate::data::server_fns::api_error;

/// The readable Dag ids for a list request; `None` means the caller reads every Dag.
#[cfg(feature = "server")]
async fn readable_dags(
    require_task_instances: bool,
) -> Result<Option<HashSet<String>>, ServerFnError> {
    let claims = auth::claims().await?;
    let user_id = claims
        .sub
        .clone()
        .ok_or_else(|| auth::server_error(401, "Not authenticated"))?;
    let permissions = airflow_fab::authorize::Permissions::load(&user_id)
        .await
        .map_err(|_| auth::server_error(500, "Internal Server Error"))?;
    if !permissions.can_read_any_dag()
        || !permissions.has("can_read", "DAG Runs")
        || (require_task_instances && !permissions.has("can_read", "Task Instances"))
    {
        return Err(auth::server_error(403, "Forbidden"));
    }
    Ok(permissions.readable_dags())
}

/// The caller's FAB permissions, for a write.
#[cfg(feature = "server")]
async fn writer() -> Result<(String, airflow_fab::authorize::Permissions), ServerFnError> {
    let claims = auth::claims().await?;
    let user_id = claims
        .sub
        .clone()
        .ok_or_else(|| auth::server_error(401, "Not authenticated"))?;
    let permissions = airflow_fab::authorize::Permissions::load(&user_id)
        .await
        .map_err(|_| auth::server_error(500, "Internal Server Error"))?;
    Ok((user_id, permissions))
}

#[cfg(feature = "server")]
fn require_dag(
    permissions: &airflow_fab::authorize::Permissions,
    method: &str,
    dag_id: &str,
    entity: airflow_fab::authorize::Entity,
) -> Result<(), ServerFnError> {
    if airflow_fab::authorize::authorize_dag(permissions, method, Some(dag_id), entity) {
        Ok(())
    } else {
        Err(auth::server_error(403, "Forbidden"))
    }
}

/// `GET /api/v2/dags/~/dagRuns` for the page's URL state.
#[get("/ui/api/dag_runs?query")]
pub async fn dag_runs(query: Option<String>) -> Result<DagRunCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        let readable = readable_dags(false).await?;
        let pool = airflow_db::pool()
            .await
            .ok_or_else(|| auth::server_error(500, "Internal Server Error"))?;
        return airflow_api_core::ui::runs::list_dag_runs(
            pool,
            query.as_deref().unwrap_or_default(),
            readable.as_ref(),
        )
        .await
        .map_err(api_error);
    }
    #[cfg(not(feature = "server"))]
    {
        let _ = query;
        unreachable!("dag_runs is a server function")
    }
}

/// `GET /api/v2/dags/{dag_id}/dagRuns` for a Dag page's Runs tab.
///
/// The path scopes the Dag exactly like the reference route: the query keeps cursor pagination
/// and every filter, and `readable_dags` carries the single Dag id. Authorization is the route's
/// `requires_access_dag(method="GET", access_entity=RUN)`: `DAG Runs` read plus the Dag object.
#[get("/ui/api/dag/{dag_id}/runs?query")]
pub async fn dag_runs_scoped(
    dag_id: String,
    query: Option<String>,
) -> Result<DagRunCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        let permissions = auth::permissions().await?;
        if !airflow_fab::authorize::authorize_dag(
            &permissions,
            "GET",
            Some(&dag_id),
            airflow_fab::authorize::Entity::Run,
        ) {
            return Err(auth::server_error(403, "Forbidden"));
        }
        let scope = HashSet::from([dag_id]);
        let pool = airflow_db::pool()
            .await
            .ok_or_else(|| auth::server_error(500, "Internal Server Error"))?;
        return airflow_api_core::ui::runs::list_dag_runs(
            pool,
            query.as_deref().unwrap_or_default(),
            Some(&scope),
        )
        .await
        .map_err(api_error);
    }
    #[cfg(not(feature = "server"))]
    {
        let _ = query;
        unreachable!("dag_runs_scoped is a server function")
    }
}

/// `GET /api/v2/dags/~/dagRuns/~/taskInstances` for the page's URL state.
#[get("/ui/api/task_instances?query")]
pub async fn task_instances(
    query: Option<String>,
) -> Result<TaskInstanceCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        let readable = readable_dags(true).await?;
        let pool = airflow_db::pool()
            .await
            .ok_or_else(|| auth::server_error(500, "Internal Server Error"))?;
        return airflow_api_core::ui::runs::list_task_instances(
            pool,
            query.as_deref().unwrap_or_default(),
            readable.as_ref(),
            None,
            None,
        )
        .await
        .map_err(api_error);
    }
    #[cfg(not(feature = "server"))]
    {
        let _ = query;
        unreachable!("task_instances is a server function")
    }
}

/// One Dag Run note/state patch (the row note and mark-as actions).
#[post("/ui/api/dag_runs/patch")]
pub async fn dag_run_patch(request: DagRunPatchRequest) -> Result<DagRunResponse, ServerFnError> {
    #[cfg(feature = "server")]
    {
        auth::require_same_origin()?;
        let (user_id, permissions) = writer().await?;
        require_dag(
            &permissions,
            "PUT",
            &request.dag_id,
            airflow_fab::authorize::Entity::Run,
        )?;
        let pool = airflow_db::pool()
            .await
            .ok_or_else(|| auth::server_error(500, "Internal Server Error"))?;
        return airflow_api_core::ui::runs::patch_dag_run(pool, &request, Some(&user_id))
            .await
            .map_err(api_error);
    }
    #[cfg(not(feature = "server"))]
    {
        let _ = request;
        unreachable!("dag_run_patch is a server function")
    }
}

/// `PATCH /api/v2/dags/~/dagRuns` (bulk update or delete).
#[post("/ui/api/dag_runs/bulk")]
pub async fn dag_runs_bulk(request: DagRunBulkRequest) -> Result<BulkResponse, ServerFnError> {
    #[cfg(feature = "server")]
    {
        auth::require_same_origin()?;
        let (user_id, permissions) = writer().await?;
        let method = if request.action == "delete" {
            "DELETE"
        } else {
            "PATCH"
        };
        for entity in &request.entities {
            require_dag(
                &permissions,
                method,
                &entity.dag_id,
                airflow_fab::authorize::Entity::Run,
            )?;
        }
        let pool = airflow_db::pool()
            .await
            .ok_or_else(|| auth::server_error(500, "Internal Server Error"))?;
        return airflow_api_core::ui::runs::bulk_dag_runs(pool, &request, Some(&user_id))
            .await
            .map_err(api_error);
    }
    #[cfg(not(feature = "server"))]
    {
        let _ = request;
        unreachable!("dag_runs_bulk is a server function")
    }
}

/// `POST /api/v2/dags/~/clearDagRuns`.
#[post("/ui/api/dag_runs/clear")]
pub async fn dag_runs_clear(
    request: DagRunClearRequest,
) -> Result<DagRunClearResponse, ServerFnError> {
    #[cfg(feature = "server")]
    {
        auth::require_same_origin()?;
        let (user_id, permissions) = writer().await?;
        for run in &request.dag_runs {
            let Some(dag_id) = run.dag_id.as_deref().filter(|dag_id| !dag_id.is_empty()) else {
                return Err(auth::server_error(
                    400,
                    "When the URL dag_id is '~', every entry must provide a concrete dag_id",
                ));
            };
            require_dag(
                &permissions,
                "PUT",
                dag_id,
                airflow_fab::authorize::Entity::Run,
            )?;
        }
        let pool = airflow_db::pool()
            .await
            .ok_or_else(|| auth::server_error(500, "Internal Server Error"))?;
        return airflow_api_core::ui::runs::clear_dag_runs(pool, &request, Some(&user_id))
            .await
            .map_err(api_error);
    }
    #[cfg(not(feature = "server"))]
    {
        let _ = request;
        unreachable!("dag_runs_clear is a server function")
    }
}

/// One Task Instance note/state patch.
#[post("/ui/api/task_instances/patch")]
pub async fn task_instance_patch(
    request: TaskInstancePatchRequest,
) -> Result<TaskInstanceCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        auth::require_same_origin()?;
        let (user_id, permissions) = writer().await?;
        require_dag(
            &permissions,
            "PATCH",
            &request.dag_id,
            airflow_fab::authorize::Entity::TaskInstance,
        )?;
        let pool = airflow_db::pool()
            .await
            .ok_or_else(|| auth::server_error(500, "Internal Server Error"))?;
        return airflow_api_core::ui::runs::patch_task_instance(pool, &request, Some(&user_id))
            .await
            .map_err(api_error);
    }
    #[cfg(not(feature = "server"))]
    {
        let _ = request;
        unreachable!("task_instance_patch is a server function")
    }
}

/// `PATCH /api/v2/dags/~/dagRuns/~/taskInstances` (bulk update or delete).
#[post("/ui/api/task_instances/bulk")]
pub async fn task_instances_bulk(
    request: TaskInstanceBulkRequest,
) -> Result<BulkResponse, ServerFnError> {
    #[cfg(feature = "server")]
    {
        auth::require_same_origin()?;
        let (user_id, permissions) = writer().await?;
        let method = if request.action == "delete" {
            "DELETE"
        } else {
            "PATCH"
        };
        for entity in &request.entities {
            require_dag(
                &permissions,
                method,
                &entity.dag_id,
                airflow_fab::authorize::Entity::TaskInstance,
            )?;
        }
        let pool = airflow_db::pool()
            .await
            .ok_or_else(|| auth::server_error(500, "Internal Server Error"))?;
        return airflow_api_core::ui::runs::bulk_task_instances(pool, &request, Some(&user_id))
            .await
            .map_err(api_error);
    }
    #[cfg(not(feature = "server"))]
    {
        let _ = request;
        unreachable!("task_instances_bulk is a server function")
    }
}

/// `POST /api/v2/dags/~/clearTaskInstances` for the selected rows.
#[post("/ui/api/task_instances/clear")]
pub async fn task_instances_clear(
    request: TaskInstanceClearRequest,
) -> Result<TaskInstanceClearResponse, ServerFnError> {
    #[cfg(feature = "server")]
    {
        auth::require_same_origin()?;
        let (user_id, permissions) = writer().await?;
        for target in &request.task_instances {
            require_dag(
                &permissions,
                "POST",
                &target.dag_id,
                airflow_fab::authorize::Entity::TaskInstance,
            )?;
        }
        let pool = airflow_db::pool()
            .await
            .ok_or_else(|| auth::server_error(500, "Internal Server Error"))?;
        return airflow_api_core::ui::runs::clear_task_instances(pool, &request, Some(&user_id))
            .await
            .map_err(api_error);
    }
    #[cfg(not(feature = "server"))]
    {
        let _ = request;
        unreachable!("task_instances_clear is a server function")
    }
}
