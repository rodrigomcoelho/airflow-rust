//! `/ui/api/required_actions*` server functions (RT-31), calling `airflow-api-core` in process.
//!
//! ADR-118: never the Python fallback. The list is the native `GET hitlDetails` collection; the
//! response writes through `airflow-api-core::ui::hitl::respond`, which mirrors the Core API PATCH
//! (`hitl.py:172-293`) including the task resume.
//!
//! Authorization mirrors the REST route: a read needs `can_read` on `HITL Detail` and on
//! `Task Instances` (`DAG Runs` + `Task Instances`) as well as the Dag
//! (`requires_access_dag(method="GET", access_entity=HITL_DETAIL|TASK_INSTANCE)`); a response
//! needs `can_edit` on `HITL Detail` and on the row's Dag. Mutations also run the same-origin
//! check from `docs/research/ui-dioxus-fullstack.md` §2.4.

#[cfg(feature = "server")]
use dioxus::prelude::ServerFnError;
use dioxus::prelude::*;

use airflow_ui_api::dto::hitl::{HitlDetailCollection, HitlResponse, HitlResponseRequest};

/// `GET /api/v2/dags/~/dagRuns/~/hitlDetails` for the page's URL state.
#[get("/ui/api/required_actions?query")]
pub async fn required_actions(
    query: Option<String>,
) -> Result<HitlDetailCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::auth;

        let readable = auth::require_dag_access(
            "GET",
            None,
            &[
                airflow_fab::authorize::Entity::HitlDetail,
                airflow_fab::authorize::Entity::TaskInstance,
            ],
        )
        .await?
        .readable_dags();
        let pool = airflow_db::pool()
            .await
            .ok_or_else(|| auth::server_error(500, "Internal Server Error"))?;
        airflow_api_core::ui::hitl::details(
            pool,
            query.as_deref().unwrap_or_default(),
            readable.as_ref(),
        )
        .await
        .map_err(crate::data::server_fns::api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `GET /api/v2/dags/{dag_id}/dagRuns/{run_id}/hitlDetails` for a detail page's table.
#[get("/ui/api/required_actions/{dag_id}/{run_id}?query")]
pub async fn required_actions_scoped(
    dag_id: String,
    run_id: String,
    query: Option<String>,
) -> Result<HitlDetailCollection, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::auth;

        let permissions = auth::require_dag_or_wildcard(
            "GET",
            &dag_id,
            &[auth::Entity::HitlDetail, auth::Entity::TaskInstance],
        )
        .await?;
        let readable = permissions.readable_dags();
        let body = airflow_api_core::ui::task_pages::task_hitl_scoped(
            &dag_id,
            &run_id,
            query.as_deref().unwrap_or_default(),
            readable.as_ref(),
        )
        .await
        .map_err(crate::data::server_fns::api_error)?;
        serde_json::from_str(&body).map_err(|_| auth::server_error(500, "Internal Server Error"))
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

/// `PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails`.
#[post("/ui/api/required_actions/respond")]
pub async fn respond_required_action(
    request: HitlResponseRequest,
) -> Result<HitlResponse, ServerFnError> {
    #[cfg(feature = "server")]
    {
        use crate::data::auth;

        auth::require_same_origin()?;
        let claims = auth::claims().await?;
        let user_id = claims
            .sub
            .clone()
            .ok_or_else(|| auth::server_error(401, "Not authenticated"))?;
        let permissions = auth::permissions().await?;
        if !airflow_fab::authorize::authorize_dag(
            &permissions,
            "PATCH",
            Some(&request.dag_id),
            airflow_fab::authorize::Entity::HitlDetail,
        ) {
            return Err(auth::server_error(403, "Forbidden"));
        }
        let pool = airflow_db::pool()
            .await
            .ok_or_else(|| auth::server_error(500, "Internal Server Error"))?;
        let user_name = airflow_api_core::ui::hitl::user_display_name(pool, &user_id)
            .await
            .map_err(crate::data::server_fns::api_error)?;
        airflow_api_core::ui::hitl::respond(pool, &request, &user_id, &user_name)
            .await
            .map_err(crate::data::server_fns::api_error)
    }
    #[cfg(not(feature = "server"))]
    {
        unreachable!("the Dioxus macro replaces the body in the client build")
    }
}

#[cfg(all(test, feature = "server"))]
mod tests {
    use super::*;
    use crate::data::server_fns::common::test_support::{
        assert_forbidden, assert_unauthorized, cross_site_request, unauthorized,
    };
    use dioxus::fullstack::FullstackContext;

    #[tokio::test]
    async fn the_read_requires_authentication_before_any_work() {
        let error = unauthorized(required_actions(None)).await;
        assert_unauthorized(error);
        let error = unauthorized(required_actions_scoped("dag".into(), "run".into(), None)).await;
        assert_unauthorized(error);
    }

    #[tokio::test]
    async fn a_cross_site_response_is_rejected_before_auth() {
        let parts = cross_site_request("POST");
        let error = FullstackContext::new(parts)
            .scope(respond_required_action(HitlResponseRequest {
                dag_id: "dag".into(),
                dag_run_id: "run".into(),
                task_id: "task".into(),
                map_index: -1,
                region_id: None,
                region_index: None,
                chosen_options: vec!["Approve".into()],
                params_input: serde_json::json!({}),
                request_created_at: None,
            }))
            .await
            .expect_err("cross-site response");
        assert_forbidden(error);
    }
}
