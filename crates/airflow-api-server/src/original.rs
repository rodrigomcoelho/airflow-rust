use std::ffi::OsString;
use std::io::Write;
use std::net::TcpListener;
use std::path::Path;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};

use airflow_fab::evictions::Evictions;
use tokio::process::{Child, Command};
use tokio::sync::watch;

const ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
const RUN: &[&str] = &["sh", "scripts/run-original-stack.sh", "{port}"];

/// The command that starts the original behind the front door. The harness starts the reference
/// compose stack; the packaged image sets `RUST_ORIGINAL_COMMAND` to the in-container Python
/// api-server (`python3.13 -m airflow api-server --port {port}`).
fn child_command(port: u16) -> (Vec<OsString>, Option<&'static str>) {
    match std::env::var("RUST_ORIGINAL_COMMAND") {
        Ok(command) if !command.trim().is_empty() => (
            command
                .split_whitespace()
                .map(|word| resolve(word, port))
                .collect(),
            None,
        ),
        _ => (
            RUN.iter().map(|word| resolve(word, port)).collect(),
            Some(ROOT),
        ),
    }
}
/// The longest the child may stay silent, before or during an answer; an active stream is not cut.
// shortcut: fixed, make it an option if a proxied route is legitimately quiet for longer.
const CHILD_IDLE_TIMEOUT: Duration = Duration::from_secs(300);
/// Time the child has to leave on SIGTERM; Docker kills the container 10s after its own.
const STOP_TIMEOUT: Duration = Duration::from_secs(5);
const FALLBACK_LOG: &str = "RUST_FALLBACK_LOG";
/// Carries the secret of the child's eviction endpoint; never taken from a client.
const EVICT_KEY_HEADER: &str = "x-rust-evict-key";

/// The child's `PYTHONPATH`: first the directory of the `sitecustomize.py` that serves the eviction
/// of FAB's cached users (`RUST_ORIGINAL_SITE` in the image), then what was there.
fn python_path() -> OsString {
    let site = std::env::var_os("RUST_ORIGINAL_SITE")
        .unwrap_or_else(|| Path::new(ROOT).join("scripts/original_site").into());
    match std::env::var_os("PYTHONPATH").filter(|rest| !rest.is_empty()) {
        Some(rest) => {
            let mut joined = site;
            joined.push(":");
            joined.push(rest);
            joined
        }
        None => site,
    }
}

fn resolve(word: &str, port: u16) -> OsString {
    let word = word.replace("{port}", &port.to_string());
    if word.starts_with('-') {
        return word.into();
    }
    let path = Path::new(ROOT).join(&word);
    let looks_like_path = word.contains('/') || word.contains('\\') || path.is_file();
    if looks_like_path && path.exists() {
        return std::path::absolute(&path).unwrap_or(path).into_os_string();
    }
    word.into()
}

fn log() -> Option<std::fs::File> {
    let path = std::env::var_os(FALLBACK_LOG)?;
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .ok()
}

/// Tells the replay harness this build counts its fallbacks, even when it makes none.
pub fn report_fallbacks() {
    let _ = log();
}

/// The task that owns the child process.
#[derive(Clone)]
struct Supervised {
    stop: Arc<watch::Sender<bool>>,
    gone: watch::Receiver<bool>,
}

impl Supervised {
    fn new(mut child: Child) -> Self {
        let (stop, mut stopping) = watch::channel(false);
        let (exited, gone) = watch::channel(false);
        tokio::spawn(async move {
            tokio::select! {
                status = child.wait() => match status {
                    Ok(status) => eprintln!("front door: the original exited ({status})"),
                    Err(err) => eprintln!("front door: waiting for the original: {err}"),
                },
                _ = stopping.changed() => terminate(child).await,
            }
            exited.send_replace(true);
        });
        Supervised {
            stop: Arc::new(stop),
            gone,
        }
    }

    async fn exited(&self) {
        let _ = self.gone.clone().wait_for(|gone| *gone).await;
    }

    async fn stop(&self) {
        self.stop.send_replace(true);
        self.exited().await;
    }
}

/// SIGTERM, so the child can finish and stop its own workers; SIGKILL if it does not leave.
async fn terminate(mut child: Child) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        // SAFETY: `id` is `Some` only while the child is not reaped, so the pid is still its own.
        unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) };
    }
    if tokio::time::timeout(STOP_TIMEOUT, child.wait())
        .await
        .is_err()
    {
        let _ = child.kill().await;
    }
}

/// The original server, started on a free port of its own.
#[derive(Clone)]
pub struct Original {
    base: String,
    /// The `[api] base_url` path without its last slash. The front door routes without it, but the
    /// original must see it: FAB's WSGI mount derives `PATH_INFO` from the full path.
    prefix: String,
    client: reqwest::Client,
    child: Option<Supervised>,
    /// The FAB users the original must drop from its cache, and the secret it takes them with.
    evictions: &'static Evictions,
    evict_key: String,
    delivering: Arc<tokio::sync::Mutex<()>>,
}

impl Original {
    pub async fn start() -> Self {
        airflow_config::ensure_rustls_provider();
        let port = TcpListener::bind("127.0.0.1:0")
            .and_then(|l| l.local_addr())
            .map(|a| a.port())
            .expect("a free port");
        let (mut command, dir) = child_command(port);
        let program = command.remove(0);
        let evict_key = uuid::Uuid::new_v4().simple().to_string();
        let mut child = Command::new(program);
        child
            .args(command)
            .args(std::env::args_os().skip(1))
            .env("PORT", port.to_string())
            // Only the front door talks to the child: `api-server --host` defaults to `[api] host`.
            .env("AIRFLOW__API__HOST", "127.0.0.1")
            .env_remove(FALLBACK_LOG)
            .env("PYTHONPATH", python_path())
            .env("RUST_ORIGINAL_EVICT_KEY", &evict_key)
            .stdin(Stdio::null())
            // A start that fails must not leave the child behind.
            .kill_on_drop(true);
        if crate::proxy::proxy_headers() {
            // The child only talks to the front door over loopback. When uvicorn's
            // `--proxy-headers` is active the front door has already decided which forwarded
            // headers are trusted and hands the child a single effective value; keeping the
            // child's own trust list away from loopback would otherwise ignore it (or, with
            // Flask ProxyFix, trust raw client headers because the peer is now 127.0.0.1).
            child.env(
                "FORWARDED_ALLOW_IPS",
                if crate::proxy::enable_proxy_fix() {
                    "__rust_front_door__"
                } else {
                    "*"
                },
            );
        }
        if let Some(dir) = dir {
            child.current_dir(dir);
        }
        let mut child = child.spawn().expect("starting the original");
        let deadline = Instant::now() + Duration::from_secs(60);
        while tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_err()
        {
            if let Ok(Some(status)) = child.try_wait() {
                panic!("the original exited ({status}) before listening on port {port}");
            }
            assert!(
                Instant::now() < deadline,
                "the original did not listen on port {port}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let client = child_client(CHILD_IDLE_TIMEOUT);
        Original {
            base: format!("http://127.0.0.1:{port}"),
            prefix: crate::base_path::root_path()
                .trim_end_matches('/')
                .to_string(),
            client,
            child: Some(Supervised::new(child)),
            evictions: &airflow_fab::evictions::PENDING,
            evict_key,
            delivering: Arc::default(),
        }
    }

    /// An original that is already listening on `port`.
    #[cfg(test)]
    pub fn stub(port: u16, root: &str) -> Self {
        airflow_config::ensure_rustls_provider();
        Original {
            base: format!("http://127.0.0.1:{port}"),
            prefix: root.trim_end_matches('/').to_string(),
            client: reqwest::Client::new(),
            child: None,
            // Their own queue: what other tests write must not reach these originals.
            evictions: Box::leak(Box::default()),
            evict_key: "test-key".to_string(),
            delivering: Arc::default(),
        }
    }

    /// Hands the pending evictions to the original and waits for its answer. `false` while one that
    /// takes access away cannot be delivered: the original must then not serve anything.
    async fn deliver_evictions(&self) -> bool {
        if self.evictions.is_empty() {
            return true;
        }
        // Requests that arrive during a delivery wait for it: an entry leaves only once answered.
        let _one = self.delivering.lock().await;
        let pending = self.evictions.snapshot();
        if pending.is_empty() {
            return true;
        }
        let users: Vec<String> = pending.iter().map(|(user, ..)| user.to_string()).collect();
        let answer = self
            .client
            .post(format!(
                "{}{}/auth/rust/evict?users={}",
                self.base,
                self.prefix,
                users.join(",")
            ))
            .header(EVICT_KEY_HEADER, &self.evict_key)
            .timeout(Duration::from_secs(5))
            .send()
            .await;
        let failure = match answer {
            Ok(answer) if answer.status() == StatusCode::NO_CONTENT => {
                self.evictions.remove(pending);
                return true;
            }
            Ok(answer) => answer.status().to_string(),
            Err(err) => err.to_string(),
        };
        eprintln!("front door: the original did not evict users {users:?}: {failure}");
        let required = pending.iter().any(|(.., required)| *required);
        self.evictions
            .remove(pending.into_iter().filter(|(.., required)| !required));
        !required
    }

    /// Resolves once the child is gone.
    pub async fn exited(&self) {
        match &self.child {
            Some(child) => child.exited().await,
            None => std::future::pending().await,
        }
    }

    pub async fn stop(&self) {
        if let Some(child) = &self.child {
            child.stop().await;
        }
    }

    #[cfg(test)]
    pub(crate) fn for_base(base: String) -> Self {
        airflow_config::ensure_rustls_provider();
        Self {
            base,
            prefix: String::new(),
            client: child_client(CHILD_IDLE_TIMEOUT),
            child: None,
            // Their own queue: what other tests write must not reach these originals.
            evictions: Box::leak(Box::default()),
            evict_key: "test-key".to_string(),
            delivering: Arc::default(),
        }
    }
}

fn child_client(idle: Duration) -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(10))
        .read_timeout(idle)
        .build()
        .expect("an HTTP client")
}

/// The reference's two `GET /api/...` catch-alls (`core_api/app.py:211-224`).
fn api_catch_all(path: &str) -> Option<Response> {
    if !path.starts_with("/api/") {
        return None;
    }
    if path == "/api/v1" || path.starts_with("/api/v1/") {
        return Some(
            (
                StatusCode::NOT_FOUND,
                [(header::CONTENT_TYPE, "application/json")],
                r#"{"error":"/api/v1 has been removed in Airflow 3, please use its upgraded version /api/v2 instead."}"#,
            )
                .into_response(),
        );
    }
    if crate::api_routes::known(path) {
        return None;
    }
    Some(
        (
            StatusCode::NOT_FOUND,
            [(header::CONTENT_TYPE, "application/json")],
            r#"{"error":"API route not found"}"#,
        )
            .into_response(),
    )
}

/// The largest body the front door buffers before handing it to the original. The native routes cap
/// at 1 MiB; a bound here keeps one client from pinning the process with an unbounded proxied body.
pub(crate) const MAX_PROXY_BODY: usize = 16 << 20;

async fn bounded(body: Body, limit: usize) -> Option<axum::body::Bytes> {
    axum::body::to_bytes(body, limit).await.ok()
}

/// A redirect to the internal fallback must not leak its loopback origin. Keep only the path,
/// query and fragment so the browser stays on the public host; absolute redirects to another
/// origin are untouched.
fn relative_location(location: &str, base: &str) -> Option<String> {
    let base = reqwest::Url::parse(base).ok()?;
    let target = reqwest::Url::parse(location).ok()?;
    if target.origin() != base.origin() {
        return None;
    }
    let mut path = target.path().to_string();
    if path.is_empty() {
        path.push('/');
    }
    if let Some(query) = target.query() {
        path.push('?');
        path.push_str(query);
    }
    if let Some(fragment) = target.fragment() {
        path.push('#');
        path.push_str(fragment);
    }
    Some(path)
}

/// The headers that stay on the front door: the body is reframed and hop-by-hop fields do not
/// survive a proxy (RFC 9110 §7.6.1).
fn forwardable(name: &axum::http::HeaderName) -> bool {
    !matches!(
        *name,
        header::CONTENT_LENGTH
            | header::TRANSFER_ENCODING
            | header::CONNECTION
            | header::TE
            | header::TRAILER
            | header::UPGRADE
            | header::PROXY_AUTHENTICATE
            | header::PROXY_AUTHORIZATION
    )
}

/// Sends the request to the original and passes its answer through. Each call is one fallback.
pub async fn proxy(State(original): State<Original>, req: Request) -> Response {
    let child_forwarded = crate::proxy::forward_to_child().then(|| crate::proxy::effective(&req));
    let (parts, body) = req.into_parts();
    let target = parts
        .uri
        .path_and_query()
        .map_or("/", |p| p.as_str())
        .to_string();
    // `core_api/app.py:211-224`: an unknown GET under `/api/` is the reference catch-all, not a
    // reason to reach the original. Known-but-unported routes (and every other method) still proxy.
    if parts.method == axum::http::Method::GET
        && let Some(response) = api_catch_all(parts.uri.path())
    {
        return response;
    }
    if let Some(mut file) = log() {
        let _ = writeln!(file, "{} {target}", parts.method);
    }
    let Some(body) = bounded(body, MAX_PROXY_BODY).await else {
        return (
            StatusCode::PAYLOAD_TOO_LARGE,
            [(header::CONTENT_TYPE, "application/json")],
            r#"{"detail":"Request body too large"}"#,
        )
            .into_response();
    };
    if !original.deliver_evictions().await {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::CONTENT_TYPE, "application/json")],
            r#"{"detail":"A user change has not reached the original yet"}"#,
        )
            .into_response();
    }
    let mut request = original
        .client
        .request(
            parts.method,
            format!("{}{}{target}", original.base, original.prefix),
        )
        .body(body);
    for (name, value) in &parts.headers {
        // The body was read and reframed by `body(...)`, so the client's framing headers are stale;
        // forwarding them with reqwest's own Content-Length is a request-smuggling shape.
        if child_forwarded.is_some()
            && matches!(name.as_str(), "x-forwarded-for" | "x-forwarded-proto")
        {
            continue;
        }
        if forwardable(name) && name.as_str() != EVICT_KEY_HEADER {
            request = request.header(name, value);
        }
    }
    if let Some(effective) = &child_forwarded {
        if let Some(value) = crate::proxy::child_forwarded_for(effective) {
            request = request.header("x-forwarded-for", value);
        }
        request = request.header("x-forwarded-proto", effective.scheme.as_str());
    }
    match request.send().await {
        Ok(answer) => {
            let mut response = Response::builder().status(answer.status());
            for (name, value) in answer.headers() {
                if name == header::TRANSFER_ENCODING || name == header::CONNECTION {
                    continue;
                }
                if name == header::LOCATION
                    && let Some(relative) = value
                        .to_str()
                        .ok()
                        .and_then(|location| relative_location(location, &original.base))
                {
                    response = response.header(name, relative);
                    continue;
                }
                response = response.header(name, value);
            }
            // Passed on as it arrives: an answer cut short fails the body, so the client sees an
            // incomplete response rather than a complete one.
            let body = axum::http::Response::<reqwest::Body>::from(answer).into_body();
            response
                .body(Body::new(body))
                .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
        }
        Err(e) => (
            StatusCode::BAD_GATEWAY,
            format!("front door: the original did not answer: {e}"),
        )
            .into_response(),
    }
}

/// Ctrl-C or SIGTERM: stop taking requests and finish the open ones.
pub async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("a SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_core::Stream;
    use std::pin::Pin;

    #[cfg(unix)]
    #[tokio::test]
    async fn the_child_is_watched_and_stopped_with_sigterm() {
        let run = |script: &str| {
            Supervised::new(Command::new("sh").args(["-c", script]).spawn().expect("sh"))
        };
        let limit = STOP_TIMEOUT - Duration::from_secs(1);

        tokio::time::timeout(limit, run("exit 3").exited())
            .await
            .expect("an exit is noticed");
        tokio::time::timeout(limit, run("exec sleep 60").stop())
            .await
            .expect("SIGTERM ends the child before the kill deadline");
    }

    #[tokio::test]
    async fn proxied_bodies_are_bounded() {
        assert!(bounded(Body::from(vec![0u8; 8]), 8).await.is_some());
        assert!(bounded(Body::from(vec![0u8; 9]), 8).await.is_none());
    }

    #[test]
    fn framing_headers_do_not_cross_the_proxy() {
        assert!(forwardable(&header::AUTHORIZATION));
        assert!(forwardable(&header::CONTENT_TYPE));
        assert!(!forwardable(&header::CONTENT_LENGTH));
        assert!(!forwardable(&header::TRANSFER_ENCODING));
        assert!(forwardable(&header::HOST));
        assert!(!forwardable(&header::CONNECTION));
    }

    #[tokio::test]
    async fn nothing_is_proxied_until_a_required_eviction_is_answered() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("address").port();
        // Answers the eviction only with the key, and tells what key a proxied request carried.
        let echo = axum::Router::new().fallback(|req: Request| async move {
            let key = req.headers().get(EVICT_KEY_HEADER).cloned();
            match (req.uri().path(), key) {
                ("/auth/rust/evict", Some(key)) if key == "test-key" => {
                    StatusCode::NO_CONTENT.into_response()
                }
                ("/auth/rust/evict", _) => StatusCode::NOT_FOUND.into_response(),
                (_, key) => format!("{}", key.is_some()).into_response(),
            }
        });
        tokio::spawn(async move { axum::serve(listener, echo).await });
        let mut original = Original::for_base(format!("http://127.0.0.1:{port}"));
        let get = || {
            Request::builder()
                .uri("/auth/login/")
                .header(EVICT_KEY_HEADER, "from a client")
                .body(Body::empty())
                .expect("request")
        };

        original.evictions.add(7, true);
        original.evict_key = "wrong".to_string();
        let refused = proxy(State(original.clone()), get()).await;
        assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(!original.evictions.is_empty());

        original.evict_key = "test-key".to_string();
        let served = proxy(State(original.clone()), get()).await;
        assert!(original.evictions.is_empty());
        let body = axum::body::to_bytes(served.into_body(), 64)
            .await
            .expect("body");
        assert_eq!(&body[..], b"false", "the client's header crossed the proxy");

        original.evictions.add(7, false);
        original.evict_key = "wrong".to_string();
        let served = proxy(State(original.clone()), get()).await;
        assert_eq!(served.status(), StatusCode::OK);
        assert!(original.evictions.is_empty());
    }

    #[tokio::test]
    async fn proxied_requests_keep_the_public_host_header() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("address").port();
        let echo = axum::Router::new().fallback(|headers: axum::http::HeaderMap| async move {
            headers
                .get(header::HOST)
                .and_then(|value| value.to_str().ok())
                .unwrap_or("missing")
                .to_string()
        });
        tokio::spawn(async move { axum::serve(listener, echo).await });

        let original = Original::for_base(format!("http://127.0.0.1:{port}"));
        let request = Request::builder()
            .uri("/auth/login/")
            .header(header::HOST, "proxy.example:8443")
            .body(Body::empty())
            .expect("request");
        let response = proxy(State(original), request).await;

        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .expect("body");
        assert_eq!(&body[..], b"proxy.example:8443");
    }

    #[tokio::test]
    async fn a_truncated_answer_is_not_passed_on_as_a_success() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("address").port();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let _ = socket.read(&mut [0; 1024]).await;
            let _ = socket
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\nabc")
                .await;
        });

        let original = Original::for_base(format!("http://127.0.0.1:{port}"));
        let request = Request::builder()
            .uri("/auth/login/")
            .body(Body::empty())
            .expect("request");
        let response = proxy(State(original), request).await;

        assert!(
            axum::body::to_bytes(response.into_body(), 1024)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn answers_are_streamed_and_a_silent_original_times_out() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("address").port();
        // Sends one chunk and never ends the first answer; never answers the second request.
        tokio::spawn(async move {
            let (mut first, _) = listener.accept().await.expect("accept");
            let _ = first.read(&mut [0; 1024]).await;
            let _ = first
                .write_all(b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n3\r\nabc\r\n")
                .await;
            let (_second, _) = listener.accept().await.expect("accept");
            std::future::pending::<()>().await;
        });

        let mut original = Original::for_base(format!("http://127.0.0.1:{port}"));
        original.client = child_client(Duration::from_millis(500));
        let get = || Request::builder().body(Body::empty()).expect("request");

        let streamed = proxy(State(original.clone()), get()).await;
        assert_eq!(streamed.status(), StatusCode::OK);
        let mut body = streamed.into_body().into_data_stream();
        let chunk = std::future::poll_fn(|cx| Pin::new(&mut body).poll_next(cx)).await;
        assert_eq!(&chunk.expect("a chunk").expect("data")[..], b"abc");
        drop(body);

        let silent = proxy(State(original), get()).await;
        assert_eq!(silent.status(), StatusCode::BAD_GATEWAY);
    }

    #[test]
    fn internal_redirects_become_relative() {
        let base = "http://127.0.0.1:33287";
        assert_eq!(
            relative_location("http://127.0.0.1:33287/auth/login/", base).as_deref(),
            Some("/auth/login/")
        );
        assert_eq!(
            relative_location("http://127.0.0.1:33287/auth/login/?next=%2Fui%2F", base).as_deref(),
            Some("/auth/login/?next=%2Fui%2F")
        );
        assert_eq!(
            relative_location("http://127.0.0.1:9999/auth/login/", base),
            None
        );
        assert_eq!(relative_location("https://evil.example/", base), None);
        assert_eq!(relative_location("/auth/login/", base), None);
    }
}
