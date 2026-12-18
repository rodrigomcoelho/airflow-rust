//! `FileTaskHandler._read_from_logs_server` (`utils/log/file_task_handler.py`): a try's log from
//! the worker's log server (`utils/serve_logs`), with the source lines 3.4.0 prints when it fails.
//!
//! The request carries the JWT `_fetch_logs_from_service` signs: HS512 with `[api] secret_key`,
//! audience `task-instance-logs`, the relative path as `filename`, valid for
//! `[webserver] log_request_clock_grace` seconds, under `[api] log_fetch_timeout_sec`. Connection
//! errors are spelled the way requests/urllib3 2.8 spell them on Linux, whatever host this runs on.

use std::time::Duration;

use jsonwebtoken::{Algorithm, EncodingKey, Header};
use serde_json::json;

const AUDIENCE: &str = "task-instance-logs";
const SECRET_KEY_HELP: &str = "!!!! Please make sure that all your Airflow components (e.g. \
schedulers, api-servers, dag-processors, workers and triggerer) have the same 'secret_key' \
configured in '[api]' section and time is synchronized on all your machines (for example with \
ntpd)\nSee more at https://airflow.apache.org/docs/apache-airflow/stable/configurations-ref.html#secret-key";
/// urllib3 prints the connection object's address; it changes every run, so this is fixed.
const CONNECTION_ADDRESS: &str = "0x7f0000000000";

/// What the log server added: source lines and the log bodies to interleave.
#[derive(Debug, Default, PartialEq)]
pub struct Served {
    pub sources: Vec<String>,
    pub contents: Vec<String>,
}

impl Served {
    fn source(line: String) -> Self {
        Served {
            sources: vec![line],
            contents: Vec::new(),
        }
    }
}

fn config_int(section: &str, key: &str) -> Option<u64> {
    airflow_config::get(section, key).and_then(|value| value.trim().parse().ok())
}

/// A `conf.getint` setting: absent takes the caller's fallback, present must parse.
fn setting_valid(value: Option<&str>) -> bool {
    value.is_none_or(|value| value.trim().parse::<u64>().is_ok())
}

/// `conf.get` of the worker port must be a valid port for `requests` to parse the URL.
fn port_valid(value: Option<&str>) -> bool {
    value.is_none_or(|value| value.trim().parse::<u16>().is_ok_and(|port| port > 0))
}

/// Invalid log fetch settings are proxied, and never mean "no timeout" or a made-up DNS error.
pub(crate) fn config_valid() -> bool {
    setting_valid(airflow_config::get("api", "log_fetch_timeout_sec").as_deref())
        && setting_valid(airflow_config::get("webserver", "log_request_clock_grace").as_deref())
        && port_valid(airflow_config::get("logging", "worker_log_server_port").as_deref())
}

/// `urljoin(f"http://{hostname}:{port}/log/", relative)` for the paths log templates render.
/// shortcut: `..`, `?` and `#` in a rendered path are not resolved like urljoin; upgrade if a
/// template produces them.
fn log_url(hostname: &str, port: &str, relative: &str) -> String {
    match relative.strip_prefix('/') {
        Some(absolute) => format!("http://{hostname}:{port}/{absolute}"),
        None => format!("http://{hostname}:{port}/log/{relative}"),
    }
}

/// `requests.utils.requote_uri` on a URL path: unsafe characters are percent-encoded.
fn requote(path: &str) -> String {
    const SAFE: &str = "!#$%&'()*+,/:;=?@[]~-._";
    path.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || SAFE.contains(c) {
                c.to_string()
            } else {
                let mut buf = [0u8; 4];
                c.encode_utf8(&mut buf)
                    .bytes()
                    .map(|byte| format!("%{byte:02X}"))
                    .collect()
            }
        })
        .collect()
}

fn pool(hostname: &str, port: &str) -> String {
    format!("HTTPConnectionPool(host='{hostname}', port={port})")
}

fn connection(hostname: &str, port: &str) -> String {
    format!("HTTPConnection(host='{hostname}', port={port})")
}

fn name_resolution(hostname: &str, port: &str, path: &str, temporary: bool) -> String {
    let (errno, text) = if temporary {
        (-3, "Temporary failure in name resolution")
    } else {
        (-2, "Name or service not known")
    };
    format!(
        "{}: Max retries exceeded with url: {path} (Caused by NameResolutionError(\"{}: Failed to \
         resolve '{hostname}' ([Errno {errno}] {text})\"))",
        pool(hostname, port),
        connection(hostname, port)
    )
}

fn new_connection(hostname: &str, port: &str, path: &str, errno: &str) -> String {
    format!(
        "{}: Max retries exceeded with url: {path} (Caused by NewConnectionError(\"{}: Failed to \
         establish a new connection: {errno}\"))",
        pool(hostname, port),
        connection(hostname, port)
    )
}

fn connect_timeout(hostname: &str, port: &str, path: &str, timeout: Option<u64>) -> String {
    let timeout = timeout.map_or("None".to_string(), |seconds| seconds.to_string());
    format!(
        "{}: Max retries exceeded with url: {path} (Caused by ConnectTimeoutError(<{} at \
         {CONNECTION_ADDRESS}>, 'Connection to {hostname} timed out. (connect timeout={timeout})'))",
        pool(hostname, port),
        connection(hostname, port)
    )
}

fn read_timeout(hostname: &str, port: &str, timeout: Option<u64>) -> String {
    let timeout = timeout.map_or("None".to_string(), |seconds| seconds.to_string());
    format!(
        "{}: Read timed out. (read timeout={timeout})",
        pool(hostname, port)
    )
}

/// `Response.raise_for_status`.
fn http_error(status: reqwest::StatusCode, url: &str) -> String {
    let side = if status.is_client_error() {
        "Client"
    } else {
        "Server"
    };
    let reason = status.canonical_reason().unwrap_or_default();
    format!("{} {side} Error: {reason} for url: {url}", status.as_u16())
}

/// The `[Errno N] text` of a failed connect, with Linux numbers.
fn errno_text(error: &std::io::Error) -> String {
    use std::io::ErrorKind;
    let (errno, text) = match error.kind() {
        ErrorKind::ConnectionRefused => (111, "Connection refused"),
        ErrorKind::HostUnreachable => (113, "No route to host"),
        ErrorKind::NetworkUnreachable => (101, "Network is unreachable"),
        ErrorKind::AddrNotAvailable => (99, "Cannot assign requested address"),
        _ => {
            return format!(
                "[Errno {}] {error}",
                error.raw_os_error().unwrap_or_default()
            );
        }
    };
    format!("[Errno {errno}] {text}")
}

fn io_source<'a>(error: &'a (dyn std::error::Error + 'static)) -> Option<&'a std::io::Error> {
    let mut current = Some(error);
    while let Some(error) = current {
        if let Some(io) = error.downcast_ref::<std::io::Error>() {
            return Some(io);
        }
        current = error.source();
    }
    None
}

fn token(relative: &str) -> Result<String, String> {
    let secret = airflow_config::secret("api", "secret_key").unwrap_or_else(|| {
        // 3.4.0 signs with a random key when none is set; the worker then answers 403.
        uuid::Uuid::new_v4().simple().to_string()
    });
    let now = chrono::Utc::now().timestamp();
    let valid_for = config_int("webserver", "log_request_clock_grace").unwrap_or(30) as i64;
    let claims = json!({
        "filename": relative,
        "jti": uuid::Uuid::new_v4().simple().to_string(),
        "aud": AUDIENCE,
        "nbf": now,
        "exp": now + valid_for,
        "iat": now,
    });
    jsonwebtoken::encode(
        &Header::new(Algorithm::HS512),
        &claims,
        &EncodingKey::from_secret(secret.as_bytes()).map_err(|err| err.to_string())?,
    )
    .map_err(|err| err.to_string())
}

/// `_read_from_logs_server` for a worker log. `local` re-reads the local folder, which 3.4.0 does
/// again on a 404 even when the caller already read it.
pub async fn read(
    hostname: Option<&str>,
    relative: &str,
    local: impl FnOnce() -> Served,
) -> Served {
    let Some(hostname) = hostname.filter(|host| !host.is_empty()) else {
        return Served::source(
            "Could not read served logs: Hostname not available for worker. Please check your \
             `hostname_callable` configuration."
                .into(),
        );
    };
    let port = airflow_config::get("logging", "worker_log_server_port")
        .map(|value| value.trim().to_string())
        .unwrap_or_else(|| "8793".into());
    let url = log_url(hostname, &port, relative);
    match fetch(hostname, &port, &url, relative).await {
        Ok((status, _)) if status == reqwest::StatusCode::FORBIDDEN => {
            Served::source(SECRET_KEY_HELP.into())
        }
        Ok((status, _)) if status == reqwest::StatusCode::NOT_FOUND => {
            let fallback = local();
            if fallback.sources.is_empty() {
                Served::source(format!(
                    "Log file not found on worker '{hostname}'. This attempt may have run on a \
                     different worker whose logs are no longer accessible. Consider configuring \
                     remote logging (S3, GCS, etc.) for log persistence."
                ))
            } else {
                fallback
            }
        }
        Ok((status, _)) if status.is_client_error() || status.is_server_error() => {
            Served::source(format!(
                "Could not read served logs: {}",
                http_error(status, &requote(&url))
            ))
        }
        Ok((_, Some(body))) => Served {
            sources: vec![url],
            contents: vec![body],
        },
        Ok((_, None)) => Served::default(),
        Err(message) => Served::source(format!("Could not read served logs: {message}")),
    }
}

/// `(status, body)`; the body only when `Content-Length` is positive, as 3.4.0 reads it.
async fn fetch(
    hostname: &str,
    port: &str,
    url: &str,
    relative: &str,
) -> Result<(reqwest::StatusCode, Option<String>), String> {
    let timeout = config_int("api", "log_fetch_timeout_sec").or(Some(5));
    let requoted = requote(url);
    let path = requoted
        .splitn(4, '/')
        .nth(3)
        .map_or("/".to_string(), |path| format!("/{path}"));
    if let Err(err) = tokio::net::lookup_host(format!("{hostname}:{port}")).await {
        let temporary = err.to_string().contains("Temporary failure");
        return Err(name_resolution(hostname, port, &path, temporary));
    }
    let mut builder = reqwest::Client::builder().no_proxy();
    if let Some(seconds) = timeout {
        builder = builder
            .connect_timeout(Duration::from_secs(seconds))
            .read_timeout(Duration::from_secs(seconds));
    }
    let client = builder.build().map_err(|err| err.to_string())?;
    let response = client
        .get(&requoted)
        .header("Authorization", token(relative)?)
        .send()
        .await
        .map_err(|err| {
            if err.is_connect() && err.is_timeout() {
                connect_timeout(hostname, port, &path, timeout)
            } else if err.is_timeout() {
                read_timeout(hostname, port, timeout)
            } else if err.is_connect() {
                let errno = io_source(&err).map_or_else(|| err.to_string(), errno_text);
                new_connection(hostname, port, &path, &errno)
            } else {
                err.to_string()
            }
        })?;
    let status = response.status();
    if status.is_client_error() || status.is_server_error() {
        return Ok((status, None));
    }
    let length = match response.headers().get(reqwest::header::CONTENT_LENGTH) {
        None => 0,
        Some(value) => {
            let text = value.to_str().unwrap_or_default();
            text.trim()
                .parse::<i64>()
                .map_err(|_| format!("invalid literal for int() with base 10: '{text}'"))?
        }
    };
    if length <= 0 {
        return Ok((status, None));
    }
    // shortcut: a body that times out mid-stream is dropped; 3.4.0 raises while interleaving.
    let body = response.bytes().await.unwrap_or_default();
    Ok((status, Some(String::from_utf8_lossy(&body).into_owned())))
}

#[cfg(test)]
mod tests {
    use super::*;

    const PATH: &str = "/log/dag_id=d/run_id=x+00:00/attempt=1.log";

    #[test]
    fn connection_errors_read_like_requests_on_linux() {
        assert_eq!(
            name_resolution("nohost-zz.invalid", "8793", PATH, false),
            "HTTPConnectionPool(host='nohost-zz.invalid', port=8793): Max retries exceeded with \
             url: /log/dag_id=d/run_id=x+00:00/attempt=1.log (Caused by NameResolutionError(\"\
             HTTPConnection(host='nohost-zz.invalid', port=8793): Failed to resolve \
             'nohost-zz.invalid' ([Errno -2] Name or service not known)\"))"
        );
        let refused = std::io::Error::from(std::io::ErrorKind::ConnectionRefused);
        assert_eq!(
            new_connection(
                "127.0.0.1",
                "1",
                "/log/a/attempt=1.log",
                &errno_text(&refused)
            ),
            "HTTPConnectionPool(host='127.0.0.1', port=1): Max retries exceeded with url: \
             /log/a/attempt=1.log (Caused by NewConnectionError(\"HTTPConnection(host='127.0.0.1', \
             port=1): Failed to establish a new connection: [Errno 111] Connection refused\"))"
        );
        assert_eq!(
            connect_timeout("10.255.255.1", "8793", "/log/a.log", Some(1)),
            "HTTPConnectionPool(host='10.255.255.1', port=8793): Max retries exceeded with url: \
             /log/a.log (Caused by ConnectTimeoutError(<HTTPConnection(host='10.255.255.1', \
             port=8793) at 0x7f0000000000>, 'Connection to 10.255.255.1 timed out. (connect \
             timeout=1)'))"
        );
        assert_eq!(
            read_timeout("127.0.0.1", "36721", Some(1)),
            "HTTPConnectionPool(host='127.0.0.1', port=36721): Read timed out. (read timeout=1)"
        );
        assert_eq!(
            http_error(
                reqwest::StatusCode::INTERNAL_SERVER_ERROR,
                "http://h:8793/log/a.log"
            ),
            "500 Server Error: Internal Server Error for url: http://h:8793/log/a.log"
        );
    }

    #[test]
    fn the_url_joins_and_requotes_like_requests() {
        assert_eq!(
            log_url("w", "8793", "dag_id=d/attempt=1.log"),
            "http://w:8793/log/dag_id=d/attempt=1.log"
        );
        assert_eq!(log_url("w", "8793", "/x.log"), "http://w:8793/x.log");
        assert_eq!(
            requote("/log/run_id=a b+00:00/é.log"),
            "/log/run_id=a%20b+00:00/%C3%A9.log"
        );
    }

    #[test]
    fn absent_or_invalid_log_fetch_settings() {
        assert!(setting_valid(None));
        assert!(setting_valid(Some("30")));
        assert!(setting_valid(Some(" 5 ")));
        assert!(!setting_valid(Some("")));
        assert!(!setting_valid(Some("abc")));
        assert!(!setting_valid(Some("-1")));
        assert!(port_valid(None));
        assert!(port_valid(Some("8793")));
        assert!(!port_valid(Some("0")));
        assert!(!port_valid(Some("abc")));
        assert!(!port_valid(Some("70000")));
    }

    #[tokio::test]
    async fn an_empty_hostname_is_reported_without_a_request() {
        let served = read(Some(""), "a.log", Served::default).await;
        assert_eq!(
            served.sources,
            [
                "Could not read served logs: Hostname not available for worker. Please check your \
              `hostname_callable` configuration."
            ]
        );
    }
}
