//! Routes of the dags family.

use super::super::*;

pub(super) fn router() -> Router<Original> {
    Router::new()
        .route("/api/v2/dagSources/{dag_id}", get(route_4).fallback(original::proxy))
        .route("/api/v2/dagStats", get(route_8).fallback(original::proxy))
        .route("/api/v2/dagTags", get(route_25).fallback(original::proxy))
        .route("/api/v2/dagWarnings", get(route_62).fallback(original::proxy))
        .route(
            "/api/v2/dags",
            get(route_21)
                .patch(route_patch_dags)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/bulk",
            patch(route_bulk_dags).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/favorite",
            post(route_63).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/unfavorite",
            post(route_64).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}",
            get(route_22)
                .patch(route_23)
                .delete(route_delete_dag)
                .fallback(original::proxy),
        )
        .route("/api/v2/dags/{dag_id}/clearTaskInstances", post(route_24).fallback(original::proxy))
        .route(
            "/api/v2/dags/{dag_id}/clearDagRuns",
            post(route_93).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/clearPartitions",
            post(route_99).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns",
            get(route_15)
                .post(route_16)
                .patch(route_bulk_dag_runs)
                .fallback(original::proxy),
        )
        // The static segment wins over `{dag_run_id}`, so a run called `list` keeps its methods.
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/list",
            post(route_dag_runs_batch)
                .get(route_17)
                .patch(route_18)
                .delete(route_65)
                .fallback(original::proxy),
        )
        .route("/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}", get(route_17).patch(route_18).delete(route_65).fallback(original::proxy))
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/wait",
            get(route_108).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/clear",
            post(route_92).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/hitlDetails",
            get(route_67).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails",
            get(route_68)
                .patch(route_hitl_patch)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails/tries/{try_number}",
            get(route_69).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store",
            get(route_70).delete(route_71).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}",
            get(route_72)
                .put(route_73)
                .patch(route_74)
                .delete(route_75)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/parseDagFile/{file_token}",
            put(route_85).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/listMapped",
            get(route_87).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dependencies",
            get(route_78).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dependencies",
            get(route_79).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs/{try_number}",
            get(route_76).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/externalLogUrl/{try_number}",
            get(route_77).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances",
            get(route_9)
                .patch(route_bulk_task_instances)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/list",
            post(route_task_instances_batch)
                .get(route_10)
                .patch(route_13)
                .delete(route_delete_ti)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}",
            get(route_10)
                .patch(route_13)
                .delete(route_delete_ti)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}",
            get(route_117).patch(route_118).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/tries",
            get(route_119).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/tries/{task_try_number}",
            get(route_120).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}",
            patch(route_109).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}/dry_run",
            patch(route_110).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dry_run",
            patch(route_106).fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dry_run",
            patch(route_107).fallback(original::proxy),
        )
        .route("/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries", get(route_11).fallback(original::proxy))
        .route("/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries/{task_try_number}", get(route_12).fallback(original::proxy))
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries",
            get(route_14)
                .post(route_xcom_post)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}",
            get(route_66)
                .patch(route_xcom_patch)
                .delete(route_xcom_delete)
                .fallback(original::proxy),
        )
        .route(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/links",
            get(route_101).fallback(original::proxy),
        )
        .route("/api/v2/dags/{dag_id}/dagVersions", get(route_19).fallback(original::proxy))
        .route(
            "/api/v2/dags/{dag_id}/dagVersions/diff",
            get(route_100).fallback(original::proxy),
        )
        .route("/api/v2/dags/{dag_id}/dagVersions/{version_number}", get(route_20).fallback(original::proxy))
        .route("/api/v2/dags/{dag_id}/details", get(route_7).fallback(original::proxy))
        .route("/api/v2/dags/{dag_id}/tasks", get(route_5).fallback(original::proxy))
        .route("/api/v2/dags/{dag_id}/tasks/{task_id}", get(route_6).fallback(original::proxy))
}

async fn route_4(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    // One source file can define Dags the caller cannot read; the reference redacts it unless the
    // file's Dag set is a subset of the caller's readable Dags (`dag_sources.py:96-107`).
    airflow_dags::handle(
        "GET /api/v2/dagSources/{dag_id}",
        path_params("/api/v2/dagSources/{dag_id}", req.uri().path()),
        req,
    )
    .await
}

async fn route_5(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/tasks",
        path_params("/api/v2/dags/{dag_id}/tasks", req.uri().path()),
        req,
    )
    .await
}

async fn route_6(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/tasks/{task_id}",
        path_params("/api/v2/dags/{dag_id}/tasks/{task_id}", req.uri().path()),
        req,
    )
    .await
}

async fn route_7(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/details",
        path_params("/api/v2/dags/{dag_id}/details", req.uri().path()),
        req,
    )
    .await
}

async fn route_8(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle("GET /api/v2/dagStats", HashMap::new(), req).await
}

async fn route_9(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params(
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances",
        req.uri().path(),
    );
    dags_or_proxy(
        original,
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances",
        params,
        req,
    )
    .await
}

async fn route_10(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_11(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_12(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries/{task_try_number}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/tries/{task_try_number}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_13(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    dags_write_or_proxy(
        original,
        "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_14(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params(
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries",
        req.uri().path(),
    );
    dags_or_proxy(
        original,
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries",
        params,
        req,
    )
    .await
}

async fn route_15(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/dags/{dag_id}/dagRuns", req.uri().path());
    dags_or_proxy(original, "GET /api/v2/dags/{dag_id}/dagRuns", params, req).await
}

async fn route_16(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/dags/{dag_id}/dagRuns", req.uri().path());
    let route = "POST /api/v2/dags/{dag_id}/dagRuns";
    let admitted = match admitted(route, &params, &req).await {
        Ok(admitted) => admitted,
        Err(response) => return response,
    };
    if admitted
        && let Some(dag_id) = params.get("dag_id")
        && ::airflow_dags::dag_has_unsupported_executor_config(dag_id).await
    {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(route, params, req).await
}

async fn route_17(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_18(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_19(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/dags/{dag_id}/dagVersions", req.uri().path());
    dags_or_proxy(
        original,
        "GET /api/v2/dags/{dag_id}/dagVersions",
        params,
        req,
    )
    .await
}

async fn route_20(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagVersions/{version_number}",
        path_params(
            "/api/v2/dags/{dag_id}/dagVersions/{version_number}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_21(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle("GET /api/v2/dags", HashMap::new(), req).await
}

async fn route_22(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}",
        path_params("/api/v2/dags/{dag_id}", req.uri().path()),
        req,
    )
    .await
}

async fn route_23(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "PATCH /api/v2/dags/{dag_id}",
        path_params("/api/v2/dags/{dag_id}", req.uri().path()),
        req,
    )
    .await
}

async fn route_24(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/dags/{dag_id}/clearTaskInstances", req.uri().path());
    let route = "POST /api/v2/dags/{dag_id}/clearTaskInstances";
    let admitted = match admitted(route, &params, &req).await {
        Ok(admitted) => admitted,
        Err(response) => return response,
    };
    let (parts, body) = req.into_parts();
    let bytes = match axum::body::to_bytes(body, 1 << 20).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return (
                axum::http::StatusCode::BAD_REQUEST,
                [(axum::http::header::CONTENT_TYPE, "application/json")],
                r#"{"detail":"body too large"}"#,
            )
                .into_response();
        }
    };
    if admitted && let Some(dag_id) = params.get("dag_id") {
        match checked_proxy_needed(
            ::airflow_dags::clear_task_instances_needs_proxy(dag_id, &bytes).await,
        )
        .await
        {
            Ok(true) => return original::proxy(State(original), rebuild(&parts, bytes)).await,
            Ok(false) => {}
            Err(response) => return response,
        }
    }
    airflow_dags::handle(route, params, rebuild(&parts, bytes)).await
}

async fn route_25(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle("GET /api/v2/dagTags", HashMap::new(), req).await
}

async fn route_117(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_118(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    dags_write_or_proxy(
        original,
        "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_119(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/tries",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/tries",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_120(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/tries/{task_try_number}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/tries/{task_try_number}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_bulk_dags(State(original): State<Original>, req: Request) -> Response {
    if write_needs_original("AIRFLOW_DAGS", &req) {
        return original::proxy(State(original), req).await;
    }
    airflow_dags_bulk::handle_bulk_dags(req).await
}

async fn route_patch_dags(State(original): State<Original>, req: Request) -> Response {
    if write_needs_original("AIRFLOW_DAGS", &req) {
        return original::proxy(State(original), req).await;
    }
    airflow_dags_bulk::handle_patch_dags(req).await
}

async fn route_bulk_dag_runs(State(original): State<Original>, req: Request) -> Response {
    if write_needs_original("AIRFLOW_DAGS", &req) || has_write_hooks().await {
        return original::proxy(State(original), req).await;
    }
    airflow_dags_bulk::handle_bulk_dag_runs(req).await
}

async fn route_bulk_task_instances(State(original): State<Original>, req: Request) -> Response {
    if write_needs_original("AIRFLOW_DAGS", &req) || has_write_hooks().await {
        return original::proxy(State(original), req).await;
    }
    match airflow_dags_bulk::unsupported_bulk_task_instances(req).await {
        Ok(req) => airflow_dags_bulk::handle_bulk_task_instances(req).await,
        Err(req) => original::proxy(State(original), *req).await,
    }
}

async fn route_delete_dag(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "DELETE /api/v2/dags/{dag_id}",
        path_params("/api/v2/dags/{dag_id}", req.uri().path()),
        req,
    )
    .await
}

async fn route_delete_ti(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "DELETE /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_62(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle("GET /api/v2/dagWarnings", HashMap::new(), req).await
}

async fn route_63(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/dags/{dag_id}/favorite", req.uri().path());
    airflow_dags::handle("POST /api/v2/dags/{dag_id}/favorite", params, req).await
}

async fn route_64(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/dags/{dag_id}/unfavorite", req.uri().path());
    airflow_dags::handle("POST /api/v2/dags/{dag_id}/unfavorite", params, req).await
}

async fn route_65(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params(
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}",
        req.uri().path(),
    );
    airflow_dags::handle(
        "DELETE /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}",
        params,
        req,
    )
    .await
}

async fn route_66(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params(
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}",
        req.uri().path(),
    );
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}",
        params,
        req,
    )
    .await
}

async fn route_xcom_post(State(original): State<Original>, req: Request) -> Response {
    if write_needs_original("AIRFLOW_DAGS", &req)
        || ::airflow_dags::xcom_write::has_legacy_rows().await
    {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "POST /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_xcom_patch(State(original): State<Original>, req: Request) -> Response {
    if write_needs_original("AIRFLOW_DAGS", &req)
        || ::airflow_dags::xcom_write::has_legacy_rows().await
    {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_xcom_delete(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") || ::airflow_dags::xcom_write::has_legacy_rows().await {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "DELETE /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{*xcom_key}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_hitl_patch(State(original): State<Original>, req: Request) -> Response {
    if write_needs_original("AIRFLOW_DAGS", &req) {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_67(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params(
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/hitlDetails",
        req.uri().path(),
    );
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/hitlDetails",
        params,
        req,
    )
    .await
}

async fn route_68(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_69(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails/tries/{try_number}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails/tries/{try_number}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_70(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_71(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "DELETE /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_72(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_73(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "PUT /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_74(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_75(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "DELETE /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{*key}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_76(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params(
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs/{try_number}",
        req.uri().path(),
    );
    let route =
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs/{try_number}";
    let admitted = match admitted(route, &params, &req).await {
        Ok(admitted) => admitted,
        Err(response) => return response,
    };
    if !admitted {
        return airflow_dags::handle(route, params, req).await;
    }
    let query = req.uri().query().unwrap_or_default().to_string();
    let native = match (
        params.get("dag_id"),
        params.get("dag_run_id"),
        params.get("task_id"),
        params.get("try_number"),
    ) {
        (Some(dag_id), Some(run_id), Some(task_id), Some(try_number)) => {
            ::airflow_dags::logs::supported(dag_id, run_id, task_id, try_number, &query).await
        }
        _ => false,
    };
    if !native {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs/{try_number}",
        params,
        req,
    )
    .await
}

async fn route_77(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    if !::airflow_dags::logs::external_supported() {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/externalLogUrl/{try_number}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/externalLogUrl/{try_number}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_78(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params(
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dependencies",
        req.uri().path(),
    );
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dependencies",
        params,
        req,
    )
    .await
}

async fn route_79(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params(
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dependencies",
        req.uri().path(),
    );
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dependencies",
        params,
        req,
    )
    .await
}

async fn route_85(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "PUT /api/v2/parseDagFile/{file_token}",
        path_params("/api/v2/parseDagFile/{file_token}", req.uri().path()),
        req,
    )
    .await
}

async fn route_87(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    dags_or_proxy(
        original,
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/listMapped",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/listMapped",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_92(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params(
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/clear",
        req.uri().path(),
    );
    let route = "POST /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/clear";
    let admitted = match admitted(route, &params, &req).await {
        Ok(admitted) => admitted,
        Err(response) => return response,
    };
    let (parts, body) = req.into_parts();
    let bytes = match axum::body::to_bytes(body, 1 << 20).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return (
                axum::http::StatusCode::BAD_REQUEST,
                [(axum::http::header::CONTENT_TYPE, "application/json")],
                r#"{"detail":"body too large"}"#,
            )
                .into_response();
        }
    };
    if admitted
        && let (Some(dag_id), Some(run_id)) = (params.get("dag_id"), params.get("dag_run_id"))
    {
        match checked_proxy_needed(
            ::airflow_dags::clear_run_needs_proxy(dag_id, run_id, &bytes).await,
        )
        .await
        {
            Ok(true) => return original::proxy(State(original), rebuild(&parts, bytes)).await,
            Ok(false) => {}
            Err(response) => return response,
        }
    }
    airflow_dags::handle(route, params, rebuild(&parts, bytes)).await
}

async fn route_93(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/dags/{dag_id}/clearDagRuns", req.uri().path());
    let route = "POST /api/v2/dags/{dag_id}/clearDagRuns";
    let admitted = match admitted(route, &params, &req).await {
        Ok(admitted) => admitted,
        Err(response) => return response,
    };
    let (parts, body) = req.into_parts();
    let bytes = match axum::body::to_bytes(body, 1 << 20).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return (
                axum::http::StatusCode::BAD_REQUEST,
                [(axum::http::header::CONTENT_TYPE, "application/json")],
                r#"{"detail":"body too large"}"#,
            )
                .into_response();
        }
    };
    if admitted && let Some(dag_id) = params.get("dag_id") {
        match checked_proxy_needed(::airflow_dags::bulk_clear_needs_proxy(dag_id, &bytes).await)
            .await
        {
            Ok(true) => {
                return original::proxy(State(original), rebuild(&parts, bytes)).await;
            }
            Ok(false) => {}
            Err(response) => return response,
        }
    }
    airflow_dags::handle(route, params, rebuild(&parts, bytes)).await
}

async fn route_99(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/dags/{dag_id}/clearPartitions", req.uri().path());
    let route = "POST /api/v2/dags/{dag_id}/clearPartitions";
    let admitted = match admitted(route, &params, &req).await {
        Ok(admitted) => admitted,
        Err(response) => return response,
    };
    let (parts, body) = req.into_parts();
    let bytes = match axum::body::to_bytes(body, 1 << 20).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return (
                axum::http::StatusCode::BAD_REQUEST,
                [(axum::http::header::CONTENT_TYPE, "application/json")],
                r#"{"detail":"body too large"}"#,
            )
                .into_response();
        }
    };
    if admitted && let Some(dag_id) = params.get("dag_id") {
        match checked_proxy_needed(
            ::airflow_dags::clear_partitions_needs_proxy(dag_id, &bytes).await,
        )
        .await
        {
            Ok(true) => {
                return original::proxy(State(original), rebuild(&parts, bytes)).await;
            }
            Ok(false) => {}
            Err(response) => return response,
        }
    }
    airflow_dags::handle(route, params, rebuild(&parts, bytes)).await
}

async fn route_100(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let params = path_params("/api/v2/dags/{dag_id}/dagVersions/diff", req.uri().path());
    airflow_dags::handle("GET /api/v2/dags/{dag_id}/dagVersions/diff", params, req).await
}

async fn route_101(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") || !::airflow_dags::extra_links_native() {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/links",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/links",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_106(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    dags_write_or_proxy(
        original,
        "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dry_run",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dry_run",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_107(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    dags_write_or_proxy(
        original,
        "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dry_run",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dry_run",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_108(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    airflow_dags::handle(
        "GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/wait",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/wait",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_109(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    dags_write_or_proxy(
        original,
        "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_110(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    dags_write_or_proxy(
        original,
        "PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}/dry_run",
        path_params(
            "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}/dry_run",
            req.uri().path(),
        ),
        req,
    )
    .await
}

async fn route_dag_runs_batch(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let route = "POST /api/v2/dags/{dag_id}/dagRuns/list";
    let params = path_params("/api/v2/dags/{dag_id}/dagRuns/list", req.uri().path());
    airflow_dags::handle_batch(route, params, req).await
}

async fn route_task_instances_batch(State(original): State<Original>, req: Request) -> Response {
    if sent_to_original("AIRFLOW_DAGS") {
        return original::proxy(State(original), req).await;
    }
    let route = "POST /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/list";
    let params = path_params(
        "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/list",
        req.uri().path(),
    );
    airflow_dags::handle_batch(route, params, req).await
}
