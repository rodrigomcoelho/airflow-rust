//! Blocking Execution API client for the Rust supervisor.
//!
//! Mirrors the Task SDK `Client` calls the Python supervisor makes: bearer token rotation from
//! `Refreshed-API-Token`, the `airflow-api-version` header, retries on transport errors and 5xx
//! (never on heartbeats) and the same error envelope returned to the task-runner.

use std::sync::{Mutex, OnceLock};
use std::time::Duration;

use reqwest::Method;
use reqwest::blocking::Client;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
use serde_json::{Value, json};

pub const API_VERSION: &str = "2026-12-01";

#[derive(Debug, Clone)]
pub struct ApiResponse {
    pub status: u16,
    pub headers: HeaderMap,
    pub body: Vec<u8>,
}

impl ApiResponse {
    pub fn success(&self) -> bool {
        (200..300).contains(&self.status)
    }

    pub fn json(&self) -> Option<Value> {
        serde_json::from_slice(&self.body).ok()
    }

    pub fn header(&self, name: &str) -> Option<String> {
        self.headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_string)
    }
}

pub struct ApiClient {
    base: String,
    http: Client,
    token: Mutex<String>,
    retries: u32,
    retry_min: f64,
    retry_max: f64,
}

fn number(section: &str, key: &str, fallback: f64) -> f64 {
    airflow_config::get(section, key)
        .and_then(|value| value.trim().parse::<f64>().ok())
        .filter(|value| value.is_finite() && *value > 0.0)
        .unwrap_or(fallback)
}

fn config_nonempty(section: &str, key: &str) -> Option<String> {
    airflow_config::get(section, key)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn config_bool(section: &str, key: &str, fallback: bool) -> bool {
    match config_nonempty(section, key) {
        Some(value) => matches!(
            value.to_ascii_lowercase().as_str(),
            "true" | "1" | "t" | "yes" | "on"
        ),
        None => fallback,
    }
}

fn execution_url_from(
    execution_url: Option<&str>,
    base_url: Option<&str>,
    port: Option<&str>,
) -> String {
    if let Some(url) = execution_url
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        return url.to_string();
    }
    let base = base_url.unwrap_or_default().trim();
    let base = if base.is_empty() || base.starts_with('/') {
        let port = port
            .and_then(|value| value.trim().parse::<u16>().ok())
            .unwrap_or(8080);
        format!("http://localhost:{port}{base}")
    } else {
        base.to_string()
    };
    format!("{}/execution/", base.trim_end_matches('/'))
}

pub(crate) fn resolve_base_url() -> String {
    let explicit = std::env::var("RUST_WORKER_EXECUTION_URL")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| config_nonempty("core", "execution_api_server_url"));
    let base_url = airflow_config::get("api", "base_url");
    let port = config_nonempty("api", "port");
    execution_url_from(explicit.as_deref(), base_url.as_deref(), port.as_deref())
}

fn build_http_client(timeout: f64) -> Result<Client, String> {
    airflow_config::ensure_rustls_provider();
    let public_certs = config_bool("api", "client_use_public_certs", true);
    let ssl_cert = config_nonempty("api", "ssl_cert");
    let ssl_ca_file = config_nonempty("api", "ssl_ca_file");
    let client_cert = config_nonempty("api", "client_ssl_cert");
    let client_key = config_nonempty("api", "client_ssl_key");
    if client_cert.is_some() != client_key.is_some() {
        return Err("Both client_ssl_cert and client_ssl_key must be set.".to_string());
    }
    let mut extra_certs = Vec::new();
    for (label, path) in [
        ("ssl_cert", ssl_cert.as_deref()),
        ("ssl_ca_file", ssl_ca_file.as_deref()),
    ] {
        let Some(path) = path else {
            continue;
        };
        let data = std::fs::read(path)
            .map_err(|err| format!("cannot read [api] {label} '{path}': {err}"))?;
        let certs = reqwest::Certificate::from_pem_bundle(&data)
            .map_err(|err| format!("invalid certificate in [api] {label} '{path}': {err}"))?;
        if certs.is_empty() {
            return Err(format!(
                "[api] {label} '{path}' does not contain a PEM certificate"
            ));
        }
        extra_certs.extend(certs);
    }
    let identity = match (client_cert, client_key) {
        (Some(cert_path), Some(key_path)) => {
            let cert = std::fs::read(&cert_path)
                .map_err(|err| format!("cannot read [api] client_ssl_cert '{cert_path}': {err}"))?;
            let key = std::fs::read(&key_path)
                .map_err(|err| format!("cannot read [api] client_ssl_key '{key_path}': {err}"))?;
            let mut combined = cert;
            combined.push(b'\n');
            combined.extend_from_slice(&key);
            Some(reqwest::Identity::from_pem(&combined).map_err(|err| {
                format!("invalid [api] client_ssl_cert/client_ssl_key pair: {err}")
            })?)
        }
        _ => None,
    };
    let mut builder = Client::builder().timeout(Duration::from_secs_f64(timeout));
    if !extra_certs.is_empty() {
        builder = if public_certs {
            builder.tls_certs_merge(extra_certs)
        } else {
            builder.tls_certs_only(extra_certs)
        };
    }
    if let Some(identity) = identity {
        builder = builder.identity(identity);
    }
    builder
        .use_rustls_tls()
        .build()
        .map_err(|err| format!("cannot create the Execution API client: {err}"))
}

/// One connection pool for every task of the process: building a client loads the TLS roots, and a
/// new pool opens a new connection. With certificate files configured each task still builds its
/// own, so a rotated file is read without a restart.
fn http_client(timeout: f64) -> Result<Client, String> {
    static SHARED: OnceLock<Client> = OnceLock::new();
    if [
        "ssl_cert",
        "ssl_ca_file",
        "client_ssl_cert",
        "client_ssl_key",
    ]
    .iter()
    .any(|key| config_nonempty("api", key).is_some())
    {
        return build_http_client(timeout);
    }
    if let Some(client) = SHARED.get() {
        return Ok(client.clone());
    }
    let client = build_http_client(timeout)?;
    Ok(SHARED.get_or_init(|| client).clone())
}

impl ApiClient {
    pub fn from_env(token: &str, _container_mode: bool) -> Result<Self, String> {
        let mut base = resolve_base_url();
        if !base.ends_with('/') {
            base.push('/');
        }
        let timeout = number("workers", "execution_api_timeout", 5.0);
        let http = http_client(timeout)?;
        let retries = airflow_config::get("workers", "execution_api_retries")
            .and_then(|value| value.trim().parse::<u32>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(5);
        Ok(Self {
            base,
            http,
            token: Mutex::new(token.to_string()),
            retries,
            retry_min: number("workers", "execution_api_retry_wait_min", 1.0),
            retry_max: number("workers", "execution_api_retry_wait_max", 90.0),
        })
    }

    pub fn token(&self) -> String {
        self.token.lock().expect("token lock").clone()
    }

    fn update_token(&self, headers: &HeaderMap) {
        if let Some(value) = headers
            .get("Refreshed-API-Token")
            .and_then(|value| value.to_str().ok())
        {
            *self.token.lock().expect("token lock") = value.to_string();
        }
    }

    fn url(&self, segments: &[&str], query: &[(&str, String)]) -> Result<reqwest::Url, String> {
        let mut url = reqwest::Url::parse(&self.base)
            .map_err(|err| format!("invalid execution API URL '{}': {err}", self.base))?;
        {
            let mut path = url
                .path_segments_mut()
                .map_err(|()| "execution API URL cannot hold path segments".to_string())?;
            path.pop_if_empty();
            for segment in segments {
                path.push(segment);
            }
        }
        if !query.is_empty() {
            let mut pairs = url.query_pairs_mut();
            for (key, value) in query {
                pairs.append_pair(key, value);
            }
        }
        Ok(url)
    }

    /// Send one request. `retry` follows the SDK client: never for heartbeats.
    pub fn request(
        &self,
        method: Method,
        segments: &[&str],
        query: &[(&str, String)],
        body: Option<&Value>,
        retry: bool,
    ) -> Result<ApiResponse, String> {
        let url = self.url(segments, query)?;
        let attempts = if retry { self.retries } else { 1 };
        let mut last_error = String::new();
        for attempt in 0..attempts {
            let mut builder = self.http.request(method.clone(), url.clone());
            builder = builder
                .header(AUTHORIZATION, format!("Bearer {}", self.token()))
                .header("airflow-api-version", API_VERSION)
                .header("user-agent", "apache-airflow-task-sdk/1.4.1");
            if let Some(body) = body {
                let encoded = serde_json::to_string(body)
                    .map_err(|err| format!("cannot encode request body: {err}"))?;
                builder =
                    builder.header(CONTENT_TYPE, HeaderValue::from_static("application/json"));
                builder = builder.body(encoded);
            }
            // A body cut short is a transport error like a failed send (the SDK client), never
            // an empty reply.
            let sent = builder.send().and_then(|response| {
                let status = response.status().as_u16();
                let headers = response.headers().clone();
                self.update_token(&headers);
                let body = response.bytes()?.to_vec();
                Ok(ApiResponse {
                    status,
                    headers,
                    body,
                })
            });
            match sent {
                Ok(reply) => {
                    if reply.status >= 500 && attempt + 1 < attempts {
                        let wait = self.backoff(attempt);
                        std::thread::sleep(Duration::from_secs_f64(wait));
                        continue;
                    }
                    return Ok(reply);
                }
                Err(err) => {
                    last_error = err.to_string();
                    if attempt + 1 < attempts {
                        let wait = self.backoff(attempt);
                        std::thread::sleep(Duration::from_secs_f64(wait));
                        continue;
                    }
                }
            }
        }
        Err(last_error)
    }

    fn backoff(&self, attempt: u32) -> f64 {
        let wait = self.retry_min * 2f64.powi(attempt as i32);
        wait.min(self.retry_max)
    }
}

/// The `ErrorResponse` body the Python supervisor sends when a handler hits an API error.
pub fn api_error_body(status: Option<u16>, response: Option<&ApiResponse>) -> Value {
    let (message, details) = match response {
        Some(response) => {
            let parsed = response.json();
            let message = parsed
                .as_ref()
                .and_then(|body| body.get("detail"))
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| {
                    if parsed.is_some() {
                        "Server returned error".to_string()
                    } else {
                        format!("HTTP status {}", response.status)
                    }
                });
            (message, parsed)
        }
        None => (String::new(), None),
    };
    json!({
        "type": "ErrorResponse",
        "error": "API_SERVER_ERROR",
        "detail": {
            "status_code": status,
            "message": message,
            "detail": details,
        },
    })
}

pub fn transport_error_body(message: &str) -> Value {
    json!({
        "type": "ErrorResponse",
        "error": "API_SERVER_ERROR",
        "detail": {
            "status_code": null,
            "message": message,
            "exception_type": "RequestError",
        },
    })
}

/// A fake Execution API: one connection per canned response, closed after it is written.
#[cfg(test)]
pub(crate) fn fake_api(responses: Vec<String>) -> ApiClient {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let base = format!("http://{}/", listener.local_addr().expect("address"));
    std::thread::spawn(move || {
        for response in responses {
            let (mut stream, _) = listener.accept().expect("accept");
            let _ = stream.read(&mut [0; 4096]);
            let _ = stream.write_all(response.as_bytes());
        }
    });
    airflow_config::ensure_rustls_provider();
    ApiClient {
        base,
        http: Client::builder().no_proxy().build().expect("client"),
        token: Mutex::new("t".to_string()),
        retries: 2,
        retry_min: 0.0,
        retry_max: 0.0,
    }
}

#[cfg(test)]
mod tests {
    use super::{ApiClient, Method, execution_url_from, fake_api};

    const CUT: &str = "HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: 9\r\n\r\n{\"a\"";
    const WHOLE: &str =
        "HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: 9\r\n\r\n{\"a\": 10}";

    #[test]
    fn two_tasks_share_one_connection() {
        use std::io::{Read as _, Write as _};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let base = format!("http://{}/", listener.local_addr().expect("address"));
        // One connection only: a second `accept` never happens.
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            while matches!(stream.read(&mut [0; 4096]), Ok(read) if read > 0) {
                let reply = b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n{}";
                if stream.write_all(reply).is_err() {
                    break;
                }
            }
        });
        for token in ["first", "second"] {
            let mut api = ApiClient::from_env(token, false).expect("client");
            api.base = base.clone();
            let reply = api
                .request(Method::GET, &["xcoms"], &[], None, false)
                .expect("reply");
            assert_eq!(reply.status, 200);
        }
    }

    #[test]
    fn a_body_cut_short_is_retried() {
        let api = fake_api(vec![CUT.into(), WHOLE.into()]);
        let reply = api
            .request(Method::GET, &["xcoms"], &[], None, true)
            .expect("second attempt");
        assert_eq!(reply.body, b"{\"a\": 10}");
    }

    #[test]
    fn a_body_cut_short_is_an_error_not_an_empty_reply() {
        let api = fake_api(vec![CUT.into()]);
        let reply = api.request(Method::GET, &["xcoms"], &[], None, false);
        assert!(reply.is_err(), "{reply:?}");
    }

    #[test]
    fn execution_url_falls_back_to_api_base_url_like_the_sdk() {
        assert_eq!(
            execution_url_from(None, None, None),
            "http://localhost:8080/execution/"
        );
        assert_eq!(
            execution_url_from(None, Some("/airflow"), Some("18080")),
            "http://localhost:18080/airflow/execution/"
        );
        assert_eq!(
            execution_url_from(None, Some("https://airflow.example"), None),
            "https://airflow.example/execution/"
        );
        assert_eq!(
            execution_url_from(
                Some("https://explicit.example/execution/"),
                Some("/x"),
                None
            ),
            "https://explicit.example/execution/"
        );
    }
}
