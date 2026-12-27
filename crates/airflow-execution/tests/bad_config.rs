//! A value `airflow.cfg` cannot interpolate fails the request with 3.4.1's 500, not the
//! connection. One test: the process environment and the parsed file are global.

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use axum::routing::get;
use tower::ServiceExt;

#[tokio::test]
async fn a_request_that_reads_a_bad_value_answers_500() {
    let cfg = std::env::temp_dir().join(format!("airflow-bad-config-{}.cfg", std::process::id()));
    std::fs::write(&cfg, "[api]\ninstance_name = 50%\n").unwrap();
    // SAFETY: this is the only test of the binary and no other thread runs yet.
    unsafe {
        std::env::set_var("AIRFLOW_CONFIG", &cfg);
        std::env::remove_var("AIRFLOW__API__INSTANCE_NAME");
    }
    let app = airflow_execution::answer_500_on_panic(axum::Router::new().route(
        "/",
        get(|| async { airflow_config::get("api", "instance_name").unwrap_or_default() }),
    ));
    // Twice: the server keeps serving after the first failure.
    for _ in 0..2 {
        let request = Request::builder().uri("/").body(Body::empty()).unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "text/plain; charset=utf-8"
        );
        let body = to_bytes(response.into_body(), 100).await.unwrap();
        assert_eq!(&body[..], b"Internal Server Error");
    }
    std::fs::remove_file(cfg).unwrap();
}
