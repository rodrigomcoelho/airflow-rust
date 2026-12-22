//! Blocking Execution API client for the Rust supervisor.
//!
//! Mirrors the Task SDK `Client` calls the Python supervisor makes: bearer token rotation from
//! `Refreshed-API-Token`, the `airflow-api-version` header, retries on transport errors and 5xx
//! (never on heartbeats) and the same error envelope returned to the task-runner.

use std::sync::Mutex;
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

impl ApiClient {
    pub fn from_env(token: &str, container_mode: bool) -> Result<Self, String> {
        let non_empty = |value: Option<String>| value.filter(|value| !value.trim().is_empty());
        let base = non_empty(std::env::var("RUST_WORKER_EXECUTION_URL").ok())
            .or_else(|| non_empty(std::env::var("AIRFLOW__CORE__EXECUTION_API_SERVER_URL").ok()))
            .or_else(|| non_empty(airflow_config::get("core", "execution_api_server_url")))
            .unwrap_or_else(|| {
                // Host harnesses with the container zygote reach the published API on localhost;
                // the packaged worker reaches its compose service by name.
                if container_mode {
                    "http://localhost:8080/execution/".to_string()
                } else {
                    "http://airflow-apiserver:8080/execution/".to_string()
                }
            });
        let mut base = base.trim().to_string();
        if !base.ends_with('/') {
            base.push('/');
        }
        let timeout = number("workers", "execution_api_timeout", 5.0);
        let http = Client::builder()
            .timeout(Duration::from_secs_f64(timeout))
            .build()
            .map_err(|err| format!("cannot create the Execution API client: {err}"))?;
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
            match builder.send() {
                Ok(response) => {
                    let status = response.status().as_u16();
                    let headers = response.headers().clone();
                    self.update_token(&headers);
                    let body = response
                        .bytes()
                        .map(|bytes| bytes.to_vec())
                        .unwrap_or_default();
                    let reply = ApiResponse {
                        status,
                        headers,
                        body,
                    };
                    if status >= 500 && attempt + 1 < attempts {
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
