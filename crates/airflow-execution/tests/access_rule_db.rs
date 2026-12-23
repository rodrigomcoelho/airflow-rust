//! The Execution API access rule of `execution_api/security.py` against the real router.
//!
//! Ignored by default: needs a PostgreSQL server in `AIRFLOW_EXECUTION_DSN`. The test creates its
//! own scratch database and drops it at the end, so the configured database is never touched. It
//! owns its whole process (one test), so it can set the JWT configuration variables.

use airflow_db::scratch::ScratchDatabase;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use serde_json::{Value, json};
use sqlx::PgPool;
use tower::ServiceExt;

const SECRET: &str = "access-rule-test-secret";
const AUDIENCE: &str = "urn:airflow.apache.org:task";
const OTHER_AUDIENCE: &str = "other-audience";
const DAG: &str = "access_dag";
const RUN: &str = "access_run";
const LIVE: &str = "00000000-0000-4000-8000-0000000000a1";
const ARCHIVED: &str = "00000000-0000-4000-8000-0000000000a2";
const UNKNOWN: &str = "00000000-0000-4000-8000-0000000000a3";
const CALLBACK: &str = "00000000-0000-4000-8000-0000000000a4";
const WATCHER: &str = "00000000-0000-0000-0000-000000000000";
const HEAD_VERSION: &str = "2026-12-01";
const OLD_VERSION: &str = "2025-04-11";

async fn seed(pool: &PgPool) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        r#"
        insert into dag_bundle (name) values ('dags-folder') on conflict do nothing;
        insert into dag (dag_id, is_paused, is_stale, bundle_name, fileloc, timetable_type,
                         partition_mapper_info, max_active_tasks, max_consecutive_failed_dag_runs,
                         has_task_concurrency_limits)
        values ('{DAG}', false, false, 'dags-folder', '/opt/airflow/dags/access.py',
                'airflow.timetables.simple.NullTimetable', '[]', 16, 0, false);
        insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date, conf)
        values (nextval('dag_run_id_seq'), '{DAG}', '{RUN}', 'manual', now(), 'running',
                '2026-11-19T00:00:00Z', '{{}}'::jsonb);
        insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                                   pool_slots, state, working_set, hostname, pid, start_date)
        values ('{LIVE}'::uuid, 'live', '{DAG}', '{RUN}', 1, 0, 'default_pool', 1,
                'running', true, 'test', 42, now()),
               ('{ARCHIVED}'::uuid, 'archived', '{DAG}', '{RUN}', 1, 0, 'default_pool', 1,
                'running', null, 'test', 42, now());
        insert into callback (id, type, fetch_method, data, state, priority_weight, created_at)
        values ('{CALLBACK}'::uuid, 'executor', 'execute', '{{}}'::jsonb, 'queued', 1, now());
        "#
    )))
    .execute(pool)
    .await
    .expect("seed");
}

fn mint(sub: &str, scope: Option<&str>, audience: &str) -> String {
    let now = chrono::Utc::now().timestamp();
    let mut claims = json!({
        "sub": sub,
        "aud": audience,
        "iat": now,
        "nbf": now,
        "exp": now + 3600,
    });
    if let Some(scope) = scope {
        claims["scope"] = json!(scope);
    }
    let mut header = Header::new(Algorithm::HS512);
    header.kid = Some("not-used".to_string());
    encode(
        &header,
        &claims,
        &EncodingKey::from_secret(SECRET.as_bytes()).expect("key"),
    )
    .expect("mint")
}

fn request(method: &str, path: &str, token: Option<&str>, version: Option<&str>) -> Request<Body> {
    let mut builder = Request::builder().method(method).uri(path);
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    if let Some(version) = version {
        builder = builder.header("airflow-api-version", version);
    }
    builder.body(Body::empty()).expect("request")
}

fn json_body(request: Request<Body>, body: Value) -> Request<Body> {
    let (mut parts, _) = request.into_parts();
    parts.headers.insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/json"),
    );
    Request::from_parts(parts, Body::from(body.to_string()))
}

async fn call(app: &axum::Router, request: Request<Body>) -> (StatusCode, String) {
    let response = app.clone().oneshot(request).await.expect("response");
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (status, String::from_utf8(body.to_vec()).expect("utf8"))
}

fn liveness_body() -> Value {
    json!({"detail": {"reason": "not_found", "message": "Task Instance not found"}})
}

fn archived_body() -> Value {
    json!({"detail": {
        "reason": "not_found",
        "message": "Task Instance not found in the working set; its attempt has been archived",
    }})
}

#[tokio::test]
#[ignore = "needs a PostgreSQL server in AIRFLOW_EXECUTION_DSN"]
async fn the_access_rule_matches_3_4_1() {
    // The test binary is its own process, so these reach the lazily loaded configuration.
    unsafe {
        std::env::set_var("AIRFLOW__API_AUTH__JWT_SECRET", SECRET);
        // A list: any element validates, the first is minted.
        std::env::set_var(
            "AIRFLOW__EXECUTION_API__JWT_AUDIENCE",
            format!("{AUDIENCE},{OTHER_AUDIENCE}"),
        );
    }
    let dsn = std::env::var("AIRFLOW_EXECUTION_DSN")
        .expect("AIRFLOW_EXECUTION_DSN (a PostgreSQL server, never the Airflow installation DSN)");
    let scratch = ScratchDatabase::migrated(&dsn).await;
    seed(scratch.pool()).await;
    let pool: &'static PgPool = Box::leak(Box::new(scratch.pool().clone()));
    let app = airflow_execution::router(pool, None);

    let heartbeat = format!("/execution/task-instances/{LIVE}/heartbeat");
    let run = format!("/execution/task-instances/{LIVE}/run");
    let hitl = format!("/execution/hitlDetails/{LIVE}");
    let xcom = format!("/execution/xcoms/{DAG}/{RUN}/live/key");
    let variable = "/execution/variables/access_key";
    let asset = "/execution/store/asset/by-name/value?name=nope&key=k";
    let dag_run_count = format!("/execution/dag-runs/count?dag_id={DAG}");

    // 401 for no credentials, 403 for a token that does not validate.
    let (status, body) = call(&app, request("PUT", &heartbeat, None, None)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body, r#"{"detail":"Missing auth token"}"#);
    // A token signed with another secret is invalid, not missing.
    let forged = {
        let now = chrono::Utc::now().timestamp();
        let claims =
            json!({"sub": LIVE, "aud": AUDIENCE, "iat": now, "nbf": now, "exp": now + 3600});
        let mut header = Header::new(Algorithm::HS512);
        header.kid = Some("not-used".to_string());
        encode(
            &header,
            &claims,
            &EncodingKey::from_secret(b"another-secret").expect("key"),
        )
        .expect("mint")
    };
    let (status, body) = call(&app, request("PUT", &heartbeat, Some(&forged), None)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body, r#"{"detail":"Invalid auth token"}"#);
    // A valid execution token reaches the handler.
    let (status, _) = call(
        &app,
        json_body(
            request("PUT", &heartbeat, Some(&mint(LIVE, None, AUDIENCE)), None),
            json!({"hostname": "test", "pid": 42}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    // Any element of the audience list validates; a token with neither does not.
    assert_eq!(
        call(
            &app,
            request(
                "GET",
                &dag_run_count,
                Some(&mint(LIVE, None, OTHER_AUDIENCE)),
                None
            )
        )
        .await
        .0,
        StatusCode::OK
    );
    let (status, _) = call(
        &app,
        request(
            "GET",
            &dag_run_count,
            Some(&mint(LIVE, None, "unheard-of")),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Token type: workload runs the task start, and is refused everywhere else.
    let (status, body) = call(
        &app,
        request(
            "PUT",
            &heartbeat,
            Some(&mint(LIVE, Some("workload"), AUDIENCE)),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        body,
        r#"{"detail":"Token type 'workload' not allowed for this endpoint. Allowed types: execution"}"#
    );
    let (status, _) = call(
        &app,
        request(
            "PATCH",
            &run,
            Some(&mint(LIVE, Some("workload"), AUDIENCE)),
            None,
        ),
    )
    .await;
    assert_ne!(status, StatusCode::UNAUTHORIZED);
    assert_ne!(status, StatusCode::FORBIDDEN);

    // ti:self: the subject must be the id in the path.
    let (status, body) = call(
        &app,
        request("GET", &hitl, Some(&mint(ARCHIVED, None, AUDIENCE)), None),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        body,
        r#"{"detail":"Token subject does not match task instance ID"}"#
    );

    // Live admission: archived is 410, unknown is 404, on the current version.
    let (status, body) = call(
        &app,
        request(
            "POST",
            &xcom,
            Some(&mint(ARCHIVED, None, AUDIENCE)),
            Some(HEAD_VERSION),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::GONE);
    assert!(body.contains("its attempt has been archived"), "{body}");
    let (status, body) = call(
        &app,
        request(
            "POST",
            &xcom,
            Some(&mint(UNKNOWN, None, AUDIENCE)),
            Some(HEAD_VERSION),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(
        serde_json::from_str::<Value>(&body).expect("json"),
        liveness_body()
    );
    // The same archived token passes the access rule before the 2026-10-30 version.
    let (status, body) = call(
        &app,
        request(
            "POST",
            &xcom,
            Some(&mint(ARCHIVED, None, AUDIENCE)),
            Some(OLD_VERSION),
        ),
    )
    .await;
    assert_ne!(status, StatusCode::GONE);
    assert!(!body.contains("archived"), "{body}");

    // A callback child's execution token (subject = callback row) mutates routes without a task
    // instance in the path; the same id without the row is 404.
    let (status, body) = call(
        &app,
        request(
            "POST",
            &xcom,
            Some(&mint(CALLBACK, None, AUDIENCE)),
            Some(HEAD_VERSION),
        ),
    )
    .await;
    assert_ne!(status, StatusCode::GONE);
    assert_ne!(
        serde_json::from_str::<Value>(&body).unwrap_or(Value::Null),
        liveness_body()
    );
    let (status, body) = call(
        &app,
        request(
            "POST",
            &xcom,
            Some(&mint(UNKNOWN, None, AUDIENCE)),
            Some(HEAD_VERSION),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(
        serde_json::from_str::<Value>(&body).expect("json"),
        liveness_body()
    );

    // Variables: allow_non_ti_writer, any live or dead attempt may write.
    let (status, _) = call(
        &app,
        request(
            "PUT",
            variable,
            Some(&mint(UNKNOWN, None, AUDIENCE)),
            Some(HEAD_VERSION),
        ),
    )
    .await;
    assert_ne!(status, StatusCode::GONE);
    assert_ne!(status, StatusCode::NOT_FOUND);

    // Asset state store: only the watcher id is exempt; another unknown subject is 404.
    let (status, _) = call(
        &app,
        request(
            "PUT",
            asset,
            Some(&mint(WATCHER, None, AUDIENCE)),
            Some(HEAD_VERSION),
        ),
    )
    .await;
    assert_ne!(status, StatusCode::NOT_FOUND);
    let (status, body) = call(
        &app,
        request(
            "PUT",
            asset,
            Some(&mint(UNKNOWN, None, AUDIENCE)),
            Some(HEAD_VERSION),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(
        serde_json::from_str::<Value>(&body).expect("json"),
        liveness_body()
    );

    // /run and /rtif are not skip_auto in 3.4.1: the automatic admission runs before the body is
    // validated, so an archived attempt is 410 even with an invalid payload.
    let archived_run = format!("/execution/task-instances/{ARCHIVED}/run");
    let archived_rtif = format!("/execution/task-instances/{ARCHIVED}/rtif");
    let (status, body) = call(
        &app,
        json_body(
            request(
                "PUT",
                &archived_rtif,
                Some(&mint(ARCHIVED, None, AUDIENCE)),
                Some(HEAD_VERSION),
            ),
            json!("not-a-dict"),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::GONE);
    assert_eq!(
        serde_json::from_str::<Value>(&body).expect("json"),
        archived_body()
    );
    let (status, _) = call(
        &app,
        json_body(
            request(
                "PATCH",
                &archived_run,
                Some(&mint(ARCHIVED, None, AUDIENCE)),
                Some(HEAD_VERSION),
            ),
            json!({}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::GONE);
    // Before 2026-10-30 the endpoint answers for itself: body validation comes first.
    let (status, _) = call(
        &app,
        json_body(
            request(
                "PUT",
                &archived_rtif,
                Some(&mint(ARCHIVED, None, AUDIENCE)),
                Some("2026-06-30"),
            ),
            json!("not-a-dict"),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let (status, _) = call(
        &app,
        json_body(
            request(
                "PATCH",
                &archived_run,
                Some(&mint(ARCHIVED, None, AUDIENCE)),
                Some("2026-06-30"),
            ),
            json!({}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);

    // state and heartbeat are skip_auto_ti_attempt_live: their handler validates the body first.
    let archived_state = format!("/execution/task-instances/{ARCHIVED}/state");
    let archived_heartbeat = format!("/execution/task-instances/{ARCHIVED}/heartbeat");
    let (status, _) = call(
        &app,
        json_body(
            request(
                "PATCH",
                &archived_state,
                Some(&mint(ARCHIVED, None, AUDIENCE)),
                Some(HEAD_VERSION),
            ),
            json!({}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let (status, _) = call(
        &app,
        json_body(
            request(
                "PUT",
                &archived_heartbeat,
                Some(&mint(ARCHIVED, None, AUDIENCE)),
                Some(HEAD_VERSION),
            ),
            json!({"hostname": "h"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);

    // The task state store has its own scope query: the automatic admission is 410 on head, and
    // the handler's 404 before it.
    let store = format!("/execution/store/ti/{ARCHIVED}/key");
    let (status, body) = call(
        &app,
        json_body(
            request(
                "PUT",
                &store,
                Some(&mint(ARCHIVED, None, AUDIENCE)),
                Some(HEAD_VERSION),
            ),
            json!({"value": 1}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::GONE);
    assert_eq!(
        serde_json::from_str::<Value>(&body).expect("json"),
        archived_body()
    );
    let (status, _) = call(
        &app,
        json_body(
            request(
                "PUT",
                &store,
                Some(&mint(ARCHIVED, None, AUDIENCE)),
                Some("2026-06-30"),
            ),
            json!({"value": 1}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
