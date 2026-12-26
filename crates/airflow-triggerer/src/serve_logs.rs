//! `[logging] trigger_log_server_port`: the triggerer's log server (`utils/serve_logs`).
//!
//! The API server fetches a try's trigger log from it
//! (`utils/log/file_task_handler.py:_read_from_logs_server`, mirror
//! `crates/airflow-dags/src/served_logs.rs`): `GET /log/<relative path>` with a JWT signed by
//! `[api] secret_key`, audience `task-instance-logs`, whose `filename` claim is exactly that path.
//! The reference serves the log directory as static files; here the request path is checked
//! against the claim and the base folder before a file is read.

use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode};
use serde::Deserialize;

const AUDIENCE: &str = "task-instance-logs";

#[derive(Deserialize)]
struct Claims {
    filename: Option<String>,
    iat: Option<i64>,
}

#[derive(Clone)]
struct Logs {
    base: PathBuf,
    secret: Option<String>,
    leeway: u64,
}

fn config_int(section: &str, key: &str, default: u64) -> u64 {
    airflow_config::get(section, key)
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(default)
}

/// `trigger_log_server_port` (fallback the deprecated `triggerer_log_server_port`, then 8794).
fn port() -> u16 {
    airflow_config::get("logging", "trigger_log_server_port")
        .or_else(|| airflow_config::get("logging", "triggerer_log_server_port"))
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(8794)
}

fn base_folder() -> PathBuf {
    PathBuf::from(
        airflow_config::get("logging", "base_log_folder")
            .unwrap_or_else(|| "/opt/airflow/logs".to_string()),
    )
}

/// Start the log server unless `--skip-serve-logs` was given. A port already in use is a
/// warning: in the reference the server is a separate process whose death does not stop the
/// triggerer.
pub async fn serve(skip: bool) -> Option<tokio::task::JoinHandle<()>> {
    if skip {
        return None;
    }
    let port = port();
    let listener = match tokio::net::TcpListener::bind(("0.0.0.0", port)).await {
        Ok(listener) => listener,
        Err(err) => {
            eprintln!("airflow-triggerer: cannot serve trigger logs on {port}: {err}");
            return None;
        }
    };
    let state = Arc::new(Logs {
        base: base_folder(),
        secret: airflow_config::secret("api", "secret_key"),
        leeway: config_int("webserver", "log_request_clock_grace", 30),
    });
    let app = Router::new()
        .route("/log/{*path}", get(log_file))
        .with_state(state);
    Some(tokio::spawn(async move {
        if let Err(err) = axum::serve(listener, app).await {
            eprintln!("airflow-triggerer: trigger log server stopped: {err}");
        }
    }))
}

async fn log_file(State(state): State<Arc<Logs>>, request: Request) -> Response {
    let uri = request.uri().path();
    let Some(encoded) = uri.strip_prefix("/log/") else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let relative = airflow_dags::query::percent_decode_path(encoded);
    let claims = match authorized(&state, &request) {
        Ok(claims) => claims,
        Err(reason) => {
            eprintln!("airflow-triggerer: trigger log denied {relative}: {reason}");
            return StatusCode::FORBIDDEN.into_response();
        }
    };
    if claims.filename.as_deref() != Some(relative.as_str()) {
        eprintln!(
            "airflow-triggerer: trigger log denied {relative}: filename claim mismatch (claim={:?})",
            claims.filename
        );
        return StatusCode::FORBIDDEN.into_response();
    }
    match read(&state.base, &relative).await {
        // The API server drops a served log without `Content-Length`
        // (`file_task_handler.py:_read_from_logs_server`).
        Some((length, body)) => (
            [
                (
                    header::CONTENT_TYPE,
                    "text/plain; charset=utf-8".to_string(),
                ),
                (header::CONTENT_LENGTH, length.to_string()),
            ],
            body,
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

/// `JWTAuthStaticFiles.validate_jwt_token`: HS512 with `[api] secret_key`, audience
/// `task-instance-logs`, `exp`/`nbf` required with `[webserver] log_request_clock_grace` leeway,
/// and an `iat` in the future rejected.
fn authorized(state: &Logs, request: &Request) -> Result<Claims, &'static str> {
    let header = request
        .headers()
        .get(header::AUTHORIZATION)
        .ok_or("missing Authorization header")?;
    let token = header
        .to_str()
        .map_err(|_| "invalid Authorization header")?
        .trim();
    let token = token.strip_prefix("Bearer ").unwrap_or(token);
    let secret = state
        .secret
        .as_deref()
        .ok_or("api secret_key is not configured")?;
    let mut validation = Validation::new(Algorithm::HS512);
    validation.set_audience(&[AUDIENCE]);
    validation.set_required_spec_claims(&["exp", "nbf", "iat"]);
    validation.leeway = state.leeway;
    validation.validate_nbf = true;
    let claims = match decode::<Claims>(
        token,
        &DecodingKey::from_secret(secret.as_bytes()).map_err(|_| "invalid secret key")?,
        &validation,
    ) {
        Ok(data) => data.claims,
        Err(err) => {
            eprintln!("airflow-triggerer: trigger log token decode error: {err}");
            return Err("invalid or expired token");
        }
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or_default();
    if claims
        .iat
        .is_some_and(|issued| issued > now + state.leeway as i64)
    {
        return Err("token iat is in the future");
    }
    Ok(claims)
}

/// `FileTaskHandler._read_from_local` through StaticFiles: a path inside the base folder only.
/// The file is streamed: a trigger log can be long and must not be loaded whole per request.
async fn read(base: &Path, relative: &str) -> Option<(u64, axum::body::Body)> {
    let path = Path::new(relative);
    let mut clean = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => clean.push(part),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => return None,
        }
    }
    let base = tokio::fs::canonicalize(base).await.ok()?;
    let full = tokio::fs::canonicalize(base.join(clean)).await.ok()?;
    if !full.starts_with(&base) || !full.is_file() {
        return None;
    }
    let file = tokio::fs::File::open(full).await.ok()?;
    let length = file.metadata().await.ok()?.len();
    let body = axum::body::Body::from_stream(FileChunks {
        // Never more than the announced length: the trigger may still be writing.
        file: tokio::io::AsyncReadExt::take(file, length),
        buffer: vec![0; 64 * 1024].into_boxed_slice(),
    });
    Some((length, body))
}

/// The file read in chunks, one chunk per poll.
struct FileChunks {
    file: tokio::io::Take<tokio::fs::File>,
    buffer: Box<[u8]>,
}

impl futures_core::Stream for FileChunks {
    type Item = std::io::Result<Vec<u8>>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        use std::task::Poll;
        use tokio::io::AsyncRead;

        let this = self.get_mut();
        let mut read = tokio::io::ReadBuf::new(&mut this.buffer);
        match std::pin::Pin::new(&mut this.file).poll_read(cx, &mut read) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(err)) => Poll::Ready(Some(Err(err))),
            Poll::Ready(Ok(())) => {
                let filled = read.filled();
                if filled.is_empty() {
                    Poll::Ready(None)
                } else {
                    Poll::Ready(Some(Ok(filled.to_vec())))
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{EncodingKey, Header};
    use serde_json::json;

    const SECRET: &str = "test-secret";

    fn state(base: &Path) -> Logs {
        Logs {
            base: base.to_owned(),
            secret: Some(SECRET.to_string()),
            leeway: 30,
        }
    }

    fn token(filename: Option<&str>, audience: &str, iat: i64) -> String {
        let claims = json!({
            "filename": filename,
            "aud": audience,
            "iat": iat,
            "nbf": iat,
            "exp": iat + 60,
            "jti": "test",
        });
        jsonwebtoken::encode(
            &Header::new(Algorithm::HS512),
            &claims,
            &EncodingKey::from_secret(SECRET.as_bytes()).expect("key"),
        )
        .expect("token")
    }

    fn request(token: &str) -> Request {
        Request::builder()
            .uri("/log/dag_id=d/x.log")
            .header(header::AUTHORIZATION, token)
            .body(axum::body::Body::empty())
            .expect("request")
    }

    fn now() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_secs() as i64
    }

    /// A token produced by Airflow 3.4.1's JWTGenerator (HS512, audience task-instance-logs,
    /// the same claims and header, and a manual run_id whose `+00:00` stays `+` in a URL path)
    /// must be accepted.
    #[test]
    fn accepts_token_from_airflow_341() {
        let logs = Logs {
            base: PathBuf::from("/tmp"),
            secret: Some(
                "test-only-log-server-secret-not-used-anywhere-else-0123456789abcdef".to_string(),
            ),
            leeway: 30,
        };
        let token = "eyJhbGciOiJIUzUxMiIsImtpZCI6Im5vdC11c2VkIiwidHlwIjoiSldUIn0.\
            eyJmaWxlbmFtZSI6ImRhZ19pZD1kL3J1bl9pZD1tYW51YWxfXzIwMjYtMDEtMDFUMDA6MDA6MDAr\
            MDA6MDAvdGFza19pZD10L2F0dGVtcHQ9MS5sb2cudHJpZ2dlci4xLmxvZyIsImp0aSI6IjA2OTIw\
            MWE5ZGFmNTQwZjk5MTVkMWJkYmRjYWFiMjAwIiwiYXVkIjoidGFzay1pbnN0YW5jZS1sb2dzIiwi\
            bmJmIjoxNzk4MzA3ODM5LCJleHAiOjIxMTM2Njc4MzksImlhdCI6MTc5ODMwNzgzOX0.\
            Tl9PP1K8bOCfnPcmQRvaPuvLcpCt5yqmqkghkQmfWVmyMiOiShs6aHKJCZCinruLr-e0V8W5ng28\
            wTB5FuJ3dQ";
        let req = Request::builder()
            .uri("/log/x")
            .header(header::AUTHORIZATION, token)
            .body(axum::body::Body::empty())
            .expect("request");
        let claims = authorized(&logs, &req).expect("3.4.1 token must decode");
        assert_eq!(
            claims.filename.as_deref(),
            Some(
                "dag_id=d/run_id=manual__2026-01-01T00:00:00+00:00/task_id=t/attempt=1.log.trigger.1.log"
            )
        );
    }

    /// A manual run_id contains `+00:00` in the path. URL path decoding must keep `+` as `+`
    /// (space is `%20` in paths); the query decoder would turn it into a space and reject the
    /// token because the filename claim would no longer match.
    #[test]
    fn manual_run_id_plus_is_not_decoded_as_space() {
        let encoded = "dag_id=d/run_id=manual__2026-01-01T00:00:00+00:00/task_id=t/attempt=1.log.trigger.1.log";
        let decoded = airflow_dags::query::percent_decode_path(encoded);
        assert_eq!(
            decoded,
            "dag_id=d/run_id=manual__2026-01-01T00:00:00+00:00/task_id=t/attempt=1.log.trigger.1.log"
        );
        // The query decoder would turn '+' into a space (wrong for paths).
        assert_eq!(
            airflow_dags::query::percent_decode(encoded),
            "dag_id=d/run_id=manual__2026-01-01T00:00:00 00:00/task_id=t/attempt=1.log.trigger.1.log"
        );
    }

    #[test]
    fn only_a_valid_token_for_the_log_audience_is_accepted() {
        let logs = state(Path::new("/tmp"));
        let good = token(Some("dag_id=d/x.log"), AUDIENCE, now());
        assert!(authorized(&logs, &request(&good)).is_ok());
        // The wrong audience, an expired token and one issued in the future are refused.
        let wrong = token(Some("dag_id=d/x.log"), "other", now());
        assert!(authorized(&logs, &request(&wrong)).is_err());
        let expired = token(Some("x"), AUDIENCE, now() - 3600);
        assert!(authorized(&logs, &request(&expired)).is_err());
        let future = token(Some("x"), AUDIENCE, now() + 3600);
        assert!(authorized(&logs, &request(&future)).is_err());
        // No secret configured: the reference signs with a random key, nothing validates.
        let keyless = Logs {
            secret: None,
            ..state(Path::new("/tmp"))
        };
        assert!(authorized(&keyless, &request(&good)).is_err());
        // A missing header is refused.
        let bare = Request::builder()
            .uri("/log/x")
            .body(axum::body::Body::empty())
            .expect("request");
        assert!(authorized(&logs, &bare).is_err());
    }

    /// The streamed body, collected: the test compares bytes, the server sends chunks.
    async fn body(read: Option<(u64, axum::body::Body)>) -> Option<Vec<u8>> {
        let (_, body) = read?;
        axum::body::to_bytes(body, usize::MAX)
            .await
            .ok()
            .map(|bytes| bytes.to_vec())
    }

    #[tokio::test]
    async fn only_files_inside_the_base_folder_are_served() {
        let dir = std::env::temp_dir().join(format!("aft-serve-{}", uuid::Uuid::new_v4()));
        let nested = dir.join("dag_id=d");
        std::fs::create_dir_all(&nested).expect("folders");
        std::fs::write(nested.join("x.log"), b"line\n").expect("file");
        assert_eq!(
            body(read(&dir, "dag_id=d/x.log").await).await.as_deref(),
            Some(b"line\n".as_slice())
        );
        assert!(
            body(read(&dir, "dag_id=d/missing.log").await)
                .await
                .is_none()
        );
        assert!(body(read(&dir, "../x").await).await.is_none());
        assert!(body(read(&dir, "/etc/passwd").await).await.is_none());
        assert!(body(read(&dir, "dag_id=d").await).await.is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The reference client reads the body only when `Content-Length` is above zero.
    #[tokio::test]
    async fn a_served_log_announces_its_length() {
        let dir = std::env::temp_dir().join(format!("aft-length-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(dir.join("dag_id=d")).expect("folders");
        std::fs::write(dir.join("dag_id=d/x.log"), b"line\n").expect("file");
        let mut request = request(&token(Some("dag_id=d/x.log"), AUDIENCE, now()));
        *request.uri_mut() = "/log/dag_id=d/x.log".parse().expect("uri");
        let response = log_file(State(Arc::new(state(&dir))), request).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CONTENT_LENGTH], "5");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
