//! `FileTaskHandler._read_from_logs_server` (`utils/log/file_task_handler.py`): a try's log from
//! the worker's or triggerer's log server (`utils/serve_logs`), with the source lines 3.4.0 prints
//! when it fails.
//!
//! The request carries the JWT `_fetch_logs_from_service` signs: HS512 with `[api] secret_key`,
//! audience `task-instance-logs`, the relative path as `filename`, valid for
//! `[webserver] log_request_clock_grace` seconds, under `[api] log_fetch_timeout_sec`. Connection
//! errors are spelled the way requests/urllib3 2.8 spell them on Linux, whatever host this runs on.

use std::fs::File;
use std::time::Duration;

use jsonwebtoken::{Algorithm, EncodingKey, Header};
use serde_json::json;
use tokio::io::{AsyncSeekExt, AsyncWriteExt};

const AUDIENCE: &str = "task-instance-logs";
const SECRET_KEY_HELP: &str = "!!!! Please make sure that all your Airflow components (e.g. \
schedulers, api-servers, dag-processors, workers and triggerer) have the same 'secret_key' \
configured in '[api]' section and time is synchronized on all your machines (for example with \
ntpd)\nSee more at https://airflow.apache.org/docs/apache-airflow/stable/configurations-ref.html#secret-key";
/// urllib3 prints the connection object's address; it changes every run, so this is fixed.
const CONNECTION_ADDRESS: &str = "0x7f0000000000";

/// What the log server added: source lines and the log files to interleave.
#[derive(Debug, Default)]
pub struct Served {
    pub sources: Vec<String>,
    pub contents: Vec<File>,
}

/// Which server 3.4.0 reads a try's served logs from: the worker at `ti.hostname`, or the
/// triggerer job linked to the try's trigger. `Trigger`'s hostname is the job's hostname, which
/// can be absent while the job row itself exists.
#[derive(Clone, Copy, Debug)]
pub enum Server<'a> {
    Worker {
        hostname: Option<&'a str>,
    },
    Trigger {
        hostname: Option<&'a str>,
        job_id: i64,
    },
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

/// A port setting for the URL `requests` parses.
fn port_valid(value: &str) -> bool {
    value.trim().parse::<u16>().is_ok_and(|port| port > 0)
}

fn port_setting(value: Option<&str>, default: &str) -> String {
    value
        .map(|value| value.trim().to_string())
        .unwrap_or_else(|| default.to_string())
}

/// `trigger_log_server_port` (fallback the deprecated `triggerer_log_server_port`, then 8794).
fn trigger_port_setting(current: Option<&str>, deprecated: Option<&str>) -> String {
    match current {
        Some(value) => value.trim().to_string(),
        None => port_setting(deprecated, "8794"),
    }
}

fn worker_port() -> String {
    port_setting(
        airflow_config::get("logging", "worker_log_server_port").as_deref(),
        "8793",
    )
}

fn trigger_port() -> String {
    trigger_port_setting(
        airflow_config::get("logging", "trigger_log_server_port").as_deref(),
        airflow_config::get("logging", "triggerer_log_server_port").as_deref(),
    )
}

/// Invalid log fetch settings are proxied, and never mean "no timeout" or a made-up DNS error.
pub(crate) fn config_valid() -> bool {
    setting_valid(airflow_config::get("api", "log_fetch_timeout_sec").as_deref())
        && setting_valid(airflow_config::get("webserver", "log_request_clock_grace").as_deref())
        && port_valid(&worker_port())
        && port_valid(&trigger_port())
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

/// `_read_from_logs_server`. `worker_hostname` is `ti.hostname`, which 3.4.0 names in a 404 even
/// when the log came from the triggerer. `local` re-reads the local folder, which 3.4.0 does again
/// on a 404 even when the caller already read it.
pub async fn read(
    server: Server<'_>,
    worker_hostname: Option<&str>,
    relative: &str,
    local: impl Future<Output = Served>,
) -> Served {
    let (hostname, kind, port, path) = match server {
        Server::Worker { hostname } => (hostname, "worker", worker_port(), relative.to_string()),
        Server::Trigger { hostname, job_id } => (
            hostname,
            "trigger",
            trigger_port(),
            format!("{relative}.trigger.{job_id}.log"),
        ),
    };
    let Some(hostname) = hostname.filter(|host| !host.is_empty()) else {
        return Served::source(format!(
            "Could not read served logs: Hostname not available for {kind}. Please check your \
             `hostname_callable` configuration."
        ));
    };
    let url = log_url(hostname, &port, &path);
    match fetch(hostname, &port, &url, &path).await {
        Ok((status, _)) if status == reqwest::StatusCode::FORBIDDEN => {
            Served::source(SECRET_KEY_HELP.into())
        }
        Ok((status, _)) if status == reqwest::StatusCode::NOT_FOUND => {
            let fallback = local.await;
            if fallback.sources.is_empty() {
                Served::source(worker_not_found(worker_hostname))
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

/// The 404 source when the local folder has no fallback; 3.4.0 interpolates `ti.hostname`
/// Python-style (`None` when missing).
fn worker_not_found(hostname: Option<&str>) -> String {
    format!(
        "Log file not found on worker '{}'. This attempt may have run on a different worker whose \
         logs are no longer accessible. Consider configuring remote logging (S3, GCS, etc.) for \
         log persistence.",
        hostname.unwrap_or("None")
    )
}

/// An unnamed temporary file, gone when closed.
fn spool_file() -> std::io::Result<File> {
    let path = std::env::temp_dir().join(format!("airflow-log-{}", uuid::Uuid::new_v4().simple()));
    let mut options = std::fs::OpenOptions::new();
    options.read(true).write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let file = options.open(&path)?;
    std::fs::remove_file(&path)?;
    Ok(file)
}

/// The body on disk instead of in memory, rewound.
async fn spool(mut response: reqwest::Response) -> std::io::Result<File> {
    let mut file = tokio::fs::File::from_std(tokio::task::spawn_blocking(spool_file).await??);
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) => file.write_all(&chunk).await?,
            Ok(None) => break,
            // shortcut: a body that times out mid-stream is dropped; 3.4.0 raises while
            // interleaving.
            Err(_) => {
                file.flush().await?;
                file.set_len(0).await?;
                break;
            }
        }
    }
    file.flush().await?;
    file.rewind().await?;
    Ok(file.into_std().await)
}

/// `(status, body)`; the body only when `Content-Length` is positive, as 3.4.0 reads it.
async fn fetch(
    hostname: &str,
    port: &str,
    url: &str,
    relative: &str,
) -> Result<(reqwest::StatusCode, Option<File>), String> {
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
    airflow_config::ensure_rustls_provider();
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
    let body = spool(response).await.map_err(|err| err.to_string())?;
    Ok((status, Some(body)))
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
        assert!(port_valid("8793"));
        assert!(!port_valid("0"));
        assert!(!port_valid("abc"));
        assert!(!port_valid("70000"));
        assert_eq!(trigger_port_setting(Some("9001"), Some("9002")), "9001");
        assert_eq!(trigger_port_setting(None, Some("9002")), "9002");
        assert_eq!(trigger_port_setting(None, None), "8794");
        assert_eq!(trigger_port_setting(Some(""), Some("9002")), "");
    }

    #[test]
    fn the_worker_not_found_message_names_python_style_hostnames() {
        assert!(worker_not_found(None).starts_with("Log file not found on worker 'None'."));
        assert!(worker_not_found(Some("")).starts_with("Log file not found on worker ''."));
        assert!(worker_not_found(Some("w")).starts_with("Log file not found on worker 'w'."));
    }

    #[tokio::test]
    async fn a_served_body_comes_back_as_a_file_from_the_start() {
        use std::io::Read;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("address").port().to_string();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let _ = socket.read(&mut [0; 4096]).await;
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\none\ntwo\n")
                .await
                .expect("write");
        });
        let url = format!("http://127.0.0.1:{port}/log/a.log");
        let (status, body) = fetch("127.0.0.1", &port, &url, "a.log")
            .await
            .expect("fetch");
        assert_eq!(status, reqwest::StatusCode::OK);
        let mut text = String::new();
        body.expect("body").read_to_string(&mut text).expect("read");
        assert_eq!(text, "one\ntwo\n");
    }

    #[tokio::test]
    async fn an_empty_hostname_is_reported_without_a_request() {
        let served = read(
            Server::Worker { hostname: Some("") },
            Some("w"),
            "a.log",
            std::future::ready(Served::default()),
        )
        .await;
        assert_eq!(
            served.sources,
            [
                "Could not read served logs: Hostname not available for worker. Please check your \
              `hostname_callable` configuration."
            ]
        );
        let served = read(
            Server::Trigger {
                hostname: None,
                job_id: 123,
            },
            Some("w"),
            "a.log",
            std::future::ready(Served::default()),
        )
        .await;
        assert_eq!(
            served.sources,
            [
                "Could not read served logs: Hostname not available for trigger. Please check your \
              `hostname_callable` configuration."
            ]
        );
    }
}
