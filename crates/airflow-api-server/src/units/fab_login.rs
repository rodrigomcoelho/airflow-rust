//! Native Apache Airflow 3.4.1 FAB database login, logout and `/auth/static/*` assets (F5).
//!
//! The routes mirror the reference Flask-AppBuilder views (`CustomAuthDBView.login`,
//! `EndSessionOnLogoutMixin.logout`, `FabIndexView.index`), the mounted FastAPI FAB logout route
//! (`api_fastapi/routes/login.py:logout`) and Flask's static blueprint. Flask-WTF CSRF tokens,
//! Flask-Session database / securecookie sessions, the `_token` JWT cookie, redirect validation
//! and the login rate limit are byte/flag-compatible with 3.4.1 so a mixed reference/Rust rollout
//! shares cookies and sessions through the same `[api] secret_key` and `session` table.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderName, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;

use airflow_fab::session::{
    self, SessionMap, SessionValue, cookie_expiry, load_cookie_session, sign_cookie_session,
    sign_session_id, unsign_session_id,
};

use super::airflow_fab::{expiration, query_value, request_host};
use crate::base_path::root_path;
use crate::original::{self, Original};

const LOGIN_TEMPLATE: &str = include_str!("../../assets/fab/templates/login.html");

include!(concat!(env!("OUT_DIR"), "/fab_static.rs"));

#[derive(Debug, Clone, Deserialize)]
struct RateLimit {
    amount: u32,
    period_seconds: u64,
    text: String,
}

#[derive(Debug, Clone, Deserialize)]
pub(super) struct FabLoginConfig {
    #[serde(default)]
    supported: bool,
    login_url: String,
    logout_url: String,
    index_redirect: String,
    app_theme: String,
    auth_user_registration: bool,
    babel_default_locale: String,
    logout_redirect_url: Option<String>,
    csrf_enabled: bool,
    csrf_check_default: bool,
    csrf_time_limit: Option<i64>,
    csrf_field_name: String,
    csrf_headers: Vec<String>,
    csrf_ssl_strict: bool,
    session_backend: String,
    session_permanent: bool,
    session_refresh_each_request: bool,
    session_cookie_name: String,
    session_cookie_httponly: bool,
    session_cookie_secure: bool,
    session_cookie_samesite: Option<String>,
    session_cookie_path: String,
    session_lifetime_seconds: i64,
    session_max_lifetime_seconds: i64,
    rate_limited: bool,
    rate_limits: Vec<RateLimit>,
    navbar_color: String,
    server_timezone: String,
    hostname: String,
    api_ssl_cert: bool,
    #[serde(default)]
    auth_role_public: Option<String>,
    #[serde(default)]
    auth_user_registration_role: Option<String>,
    #[serde(default)]
    password_hash_method: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Backend {
    Database,
    SecureCookie,
}

impl FabLoginConfig {
    fn backend(&self) -> Option<Backend> {
        match self.session_backend.as_str() {
            "database" => Some(Backend::Database),
            "securecookie" => Some(Backend::SecureCookie),
            _ => None,
        }
    }

    fn native_ok(&self) -> bool {
        self.supported
            && self.backend().is_some()
            && self.app_theme.is_empty()
            && !self.auth_user_registration
            && self.csrf_enabled
            && self.csrf_check_default
            && self.csrf_field_name == "csrf_token"
            && self.babel_default_locale == "en"
            && !::airflow_auth::simple::enabled()
            && !sent_to_original("AIRFLOW_FAB")
    }
}

fn sent_to_original(unit: &str) -> bool {
    std::env::var(format!("RUST_ORIGINAL_UNIT_{unit}")).is_ok_and(|value| value == "original")
}

async fn raw_config() -> Option<FabLoginConfig> {
    let value = ::airflow_dags::fab_login_config().await.ok()?;
    serde_json::from_value(value).ok()
}

async fn native_config() -> Option<FabLoginConfig> {
    raw_config().await.filter(FabLoginConfig::native_ok)
}

/// FAB token login (`POST /auth/token`) needs the same parsed settings; when the snapshot is
/// unavailable or the configuration is unsupported, the caller falls back to the reference
/// process instead of running without its rate limits.
pub(super) async fn token_config() -> Option<FabLoginConfig> {
    raw_config().await.filter(|cfg| cfg.supported)
}

/// The settings the users/roles API depends on.
pub(super) struct FabApiConfig {
    pub registration_role: Option<String>,
    pub database_sessions: bool,
}

/// `None` leaves the API to the reference: an unsupported configuration, anonymous access through
/// a public role, or a password hash method other than the one written here.
pub(super) async fn api_config() -> Option<FabApiConfig> {
    let cfg = token_config().await?;
    let public = cfg
        .auth_role_public
        .as_deref()
        .is_some_and(|role| !role.is_empty());
    if public || cfg.password_hash_method != "scrypt" {
        return None;
    }
    Some(FabApiConfig {
        database_sessions: cfg.backend()? == Backend::Database,
        registration_role: cfg.auth_user_registration_role,
    })
}

fn now_seconds() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or_default()
}

fn now_float() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs_f64())
        .unwrap_or_default()
}

fn html_escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&#34;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(ch),
        }
    }
    out
}

fn python_unquote(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let hex = |at: usize| {
            bytes
                .get(at)
                .and_then(|byte| char::from(*byte).to_digit(16))
        };
        if bytes[index] == b'%'
            && let (Some(high), Some(low)) = (hex(index + 1), hex(index + 2))
        {
            out.push((high * 16 + low) as u8);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(out).unwrap_or_else(|_| text.to_string())
}

const WHATWG_C0_SPACE: &str = "\x00\x01\x02\x03\x04\x05\x06\x07\x08\t\n\x0b\x0c\r\x0e\x0f\x10\x11\x12\x13\x14\x15\x16\x17\x18\x19\x1a\x1b\x1c\x1d\x1e\x1f ";

#[derive(Debug, Clone, PartialEq, Eq)]
struct SplitUrl {
    scheme: String,
    netloc: String,
    path: String,
    query: String,
    fragment: String,
}

fn split_url(input: &str, default_scheme: &str) -> Result<SplitUrl, ()> {
    let mut url = input
        .trim_start_matches(|ch: char| ch <= ' ' && WHATWG_C0_SPACE.contains(ch))
        .to_string();
    let mut scheme = default_scheme
        .trim_matches(|ch: char| ch <= ' ' && WHATWG_C0_SPACE.contains(ch))
        .to_string();
    for unsafe_byte in ['\t', '\r', '\n'] {
        url = url.replace(unsafe_byte, "");
        scheme = scheme.replace(unsafe_byte, "");
    }
    let mut netloc = String::new();
    let mut query = String::new();
    let mut fragment = String::new();
    if let Some(colon) = url.find(':') {
        let candidate = &url[..colon];
        let valid_scheme = !candidate.is_empty()
            && candidate
                .chars()
                .next()
                .is_some_and(|first| first.is_ascii_alphabetic())
            && candidate
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '+' | '-' | '.'));
        if valid_scheme {
            scheme = candidate.to_ascii_lowercase();
            url = url[colon + 1..].to_string();
        }
    }
    if let Some(rest) = url.strip_prefix("//") {
        let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        netloc = rest[..end].to_string();
        if (netloc.contains('[') && !netloc.contains(']'))
            || (netloc.contains(']') && !netloc.contains('['))
        {
            return Err(());
        }
        url = rest[end..].to_string();
    }
    if let Some((before, after)) = url.split_once('#') {
        fragment = after.to_string();
        url = before.to_string();
    }
    if let Some((before, after)) = url.split_once('?') {
        query = after.to_string();
        url = before.to_string();
    }
    Ok(SplitUrl {
        scheme,
        netloc,
        path: url,
        query,
        fragment,
    })
}

fn url_unsplit(parts: &SplitUrl) -> String {
    let mut url = parts.path.clone();
    if !parts.netloc.is_empty() {
        if !url.is_empty() && !url.starts_with('/') {
            url = format!("/{url}");
        }
        url = format!("//{}{url}", parts.netloc);
    } else if url.starts_with("//")
        || (!parts.scheme.is_empty()
            && matches!(parts.scheme.as_str(), "http" | "https" | "ftp" | "file")
            && (url.is_empty() || url.starts_with('/')))
    {
        url = format!("//{url}");
    }
    if !parts.scheme.is_empty() {
        url = format!("{}:{url}", parts.scheme);
    }
    if !parts.query.is_empty() {
        url.push('?');
        url.push_str(&parts.query);
    }
    if !parts.fragment.is_empty() {
        url.push('#');
        url.push_str(&parts.fragment);
    }
    url
}

/// Python `urllib.parse.urljoin(base, url)` for the schemes the login `next` URL can carry.
fn urljoin(base: &str, url: &str) -> Result<String, ()> {
    if base.is_empty() {
        return Ok(url.to_string());
    }
    if url.is_empty() {
        return Ok(base.to_string());
    }
    let base_parts = split_url(base, "")?;
    let mut parts = split_url(url, &base_parts.scheme)?;
    let uses_relative = |scheme: &str| {
        matches!(
            scheme,
            "" | "ftp"
                | "hdl"
                | "prospero"
                | "http"
                | "imap"
                | "https"
                | "shttp"
                | "rtsp"
                | "rtspu"
                | "sip"
                | "sips"
                | "mms"
                | "sftp"
                | "tel"
        )
    };
    let uses_netloc = |scheme: &str| {
        matches!(
            scheme,
            "" | "ftp" | "http" | "https" | "sftp" | "ws" | "wss"
        )
    };
    if parts.scheme != base_parts.scheme || !uses_relative(&parts.scheme) {
        return Ok(url.to_string());
    }
    if uses_netloc(&parts.scheme) && !parts.netloc.is_empty() {
        return Ok(url_unsplit(&parts));
    }
    parts.netloc = base_parts.netloc.clone();
    if parts.path.is_empty() {
        parts.path = base_parts.path.clone();
        if parts.query.is_empty() {
            parts.query = base_parts.query.clone();
        }
        return Ok(url_unsplit(&parts));
    }
    let mut base_segments: Vec<&str> = base_parts.path.split('/').collect();
    if base_segments.last().copied() != Some("") {
        base_segments.pop();
    }
    let segments: Vec<String> = if parts.path.starts_with('/') {
        parts.path.split('/').map(str::to_string).collect()
    } else {
        let mut combined: Vec<String> = base_segments.iter().map(|item| item.to_string()).collect();
        let path_segments: Vec<String> = parts.path.split('/').map(str::to_string).collect();
        combined.extend(path_segments);
        if combined.len() > 1 {
            let middle: Vec<String> = combined[1..combined.len() - 1]
                .iter()
                .filter(|segment| !segment.is_empty())
                .cloned()
                .collect();
            let mut filtered = vec![combined[0].clone()];
            filtered.extend(middle);
            filtered.push(combined[combined.len() - 1].clone());
            combined = filtered;
        }
        combined
    };
    let mut resolved: Vec<String> = Vec::new();
    for segment in &segments {
        if segment == ".." {
            resolved.pop();
        } else if segment == "." {
            continue;
        } else {
            resolved.push(segment.clone());
        }
    }
    if matches!(segments.last().map(String::as_str), Some(".") | Some("..")) {
        resolved.push(String::new());
    }
    let path = resolved.join("/");
    parts.path = if path.is_empty() {
        "/".to_string()
    } else {
        path
    };
    Ok(url_unsplit(&parts))
}

/// FAB's `get_safe_url` (`providers/fab/www/views.py:97-115`): only same-host http/https targets
/// survive; any semicolon, other authority or malformed URL falls back to the FAB index.
fn fab_safe_url(next: Option<&str>, host_url: &str, index_url: &str) -> String {
    let Some(raw) = next.filter(|value| !value.is_empty()) else {
        return index_url.to_string();
    };
    if python_unquote(raw).contains(';') {
        return index_url.to_string();
    }
    let trimmed = raw.trim_start_matches(|ch: char| ch <= ' ' && WHATWG_C0_SPACE.contains(ch));
    let Ok(base) = split_url(host_url, "") else {
        return index_url.to_string();
    };
    let Ok(joined) = urljoin(host_url, trimmed) else {
        return index_url.to_string();
    };
    let Ok(target) = split_url(&joined, "") else {
        return index_url.to_string();
    };
    if !matches!(target.scheme.as_str(), "http" | "https") || target.netloc != base.netloc {
        return index_url.to_string();
    }
    url_unsplit(&target)
}

fn request_host_url(req_host: Option<&str>, scheme: &str) -> String {
    let host = req_host
        .filter(|host| !host.is_empty())
        .unwrap_or("localhost");
    format!("{scheme}://{host}/")
}

pub(super) fn request_remote(req: &Request) -> String {
    crate::proxy::effective(req).client
}

fn user_agent(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::USER_AGENT)
        .and_then(|value| value.to_str().ok())
}

fn cookie_value(headers: &HeaderMap, name: &str) -> Option<String> {
    let mut found = None;
    for header in headers.get_all(header::COOKIE) {
        let Ok(text) = header.to_str() else {
            continue;
        };
        for chunk in text.split(';') {
            let (key, value) = chunk.split_once('=').unwrap_or(("", chunk));
            if key.trim() == name {
                let trimmed = value.trim();
                let unquoted = trimmed
                    .strip_prefix('"')
                    .and_then(|rest| rest.strip_suffix('"'))
                    .unwrap_or(trimmed);
                found = Some(unquoted.to_string());
            }
        }
    }
    found
}

fn append_header(response: &mut Response, name: HeaderName, value: &str) {
    if let Ok(value) = value.parse() {
        response.headers_mut().append(name, value);
    }
}

fn html_body_response(
    status: StatusCode,
    body: String,
    vary: &str,
    extra: &[(HeaderName, String)],
) -> Response {
    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
        .header(header::VARY, vary)
        .header(header::CONTENT_LENGTH, body.len().to_string());
    for (name, value) in extra {
        builder = builder.header(name.clone(), value.as_str());
    }
    builder
        .body(axum::body::Body::from(body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn empty_response(status: StatusCode, headers: &[(HeaderName, &str)]) -> Response {
    let mut builder = Response::builder().status(status);
    for (name, value) in headers {
        builder = builder.header(name.clone(), *value);
    }
    builder
        .body(axum::body::Body::empty())
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn base_headers(
    builder: axum::http::response::Builder,
    no_cache: bool,
) -> axum::http::response::Builder {
    let builder = builder.header(header::VARY, "Cookie, Accept-Encoding");
    if no_cache {
        builder
            .header(
                header::CACHE_CONTROL,
                "no-store, no-cache, must-revalidate, max-age=0",
            )
            .header(header::PRAGMA, "no-cache")
            .header(header::EXPIRES, "0")
    } else {
        builder
    }
}

pub(super) fn accepts_gzip(headers: &HeaderMap) -> bool {
    headers
        .get(header::ACCEPT_ENCODING)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.contains("gzip"))
}

fn content_type_excluded(content_type: &str) -> bool {
    let base = content_type
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let family = base.split('/').next().unwrap_or_default();
    matches!(
        base.as_str(),
        "application/grpc"
            | "application/gzip"
            | "application/x-gzip"
            | "application/zip"
            | "font/woff"
            | "font/woff2"
            | "text/event-stream"
    ) || matches!(family, "audio" | "video")
        || matches!(
            base.as_str(),
            "image/avif" | "image/gif" | "image/jpeg" | "image/png" | "image/webp"
        )
}

pub(super) fn gzip_bytes(bytes: &[u8]) -> Option<Vec<u8>> {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(bytes).ok()?;
    encoder.finish().ok()
}

fn html_response(
    status: StatusCode,
    body: String,
    no_cache: bool,
    headers: &HeaderMap,
    head_only: bool,
) -> Response {
    let raw = body.into_bytes();
    let full_len = raw.len();
    let mut payload = raw;
    let mut gzipped = false;
    if !head_only
        && full_len >= 500
        && accepts_gzip(headers)
        && let Some(compressed) = gzip_bytes(&payload)
    {
        payload = compressed;
        gzipped = true;
    }
    let content_length = if gzipped { payload.len() } else { full_len };
    let mut builder = base_headers(
        Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, "text/html; charset=utf-8"),
        no_cache,
    )
    .header(header::CONTENT_LENGTH, content_length.to_string());
    if gzipped {
        builder = builder.header(header::CONTENT_ENCODING, "gzip");
    }
    let body = if head_only {
        axum::body::Body::empty()
    } else {
        axum::body::Body::from(payload)
    };
    builder
        .body(body)
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn redirect_body(location: &str) -> String {
    let escaped = html_escape(location);
    format!(
        "<!doctype html>\n<html lang=en>\n<title>Redirecting...</title>\n<h1>Redirecting...</h1>\n<p>You should be redirected automatically to the target URL: <a href=\"{escaped}\">{escaped}</a>. If not, click the link.\n"
    )
}

fn redirect_response(
    status: StatusCode,
    location: &str,
    no_cache: bool,
    _headers: &HeaderMap,
    head_only: bool,
) -> Response {
    let body = redirect_body(location);
    let raw = body.into_bytes();
    let full_len = raw.len();
    let builder = base_headers(
        Response::builder()
            .status(status)
            .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
            .header(header::LOCATION, location)
            .header(header::CONTENT_LENGTH, full_len.to_string()),
        no_cache,
    );
    let body = if head_only {
        axum::body::Body::empty()
    } else {
        axum::body::Body::from(raw)
    };
    builder
        .body(body)
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn werkzeug_error(
    status: StatusCode,
    name: &str,
    description: &str,
    vary_accept: bool,
) -> Response {
    let escaped = html_escape(description);
    let code = status.as_u16();
    let body = format!(
        "<!doctype html>\n<html lang=en>\n<title>{code} {name}</title>\n<h1>{name}</h1>\n<p>{escaped}</p>\n"
    );
    let vary = if vary_accept {
        "Cookie, Accept-Encoding"
    } else {
        "Cookie"
    };
    html_body_response(status, body, vary, &[])
}

fn csrf_error(reason: &str) -> Response {
    werkzeug_error(StatusCode::BAD_REQUEST, "Bad Request", reason, true)
}

fn method_not_allowed(allow: &str) -> Response {
    let body = "<!doctype html>\n<html lang=en>\n<title>405 Method Not Allowed</title>\n<h1>Method Not Allowed</h1>\n<p>The method is not allowed for the requested URL.</p>\n".to_string();
    html_body_response(
        StatusCode::METHOD_NOT_ALLOWED,
        body,
        "Cookie, Accept-Encoding",
        &[(header::ALLOW, allow.to_string())],
    )
}

fn error_404(root: &str) -> Response {
    let prefix = format!("{root}auth/static");
    let body = format!(
        "\n\n<!DOCTYPE html>\n<html lang=\"en\">\n  <head>\n    <title>Airflow 404</title>\n    <link rel=\"icon\" type=\"image/png\" href=\"{prefix}/pin_32.png\">\n  </head>\n  <body>\n    <div style=\"font-family: verdana; text-align: center; margin-top: 200px;\">\n      <img src=\"{prefix}/pin_100.png\" width=\"50px\" alt=\"pin-logo\" />\n      <h1>Airflow 404</h1>\n      <p>Page cannot be found.</p>\n      <a href=\"/\">Return to the main page</a>\n      <p></p>\n    </div>\n  </body>\n</html>"
    );
    html_body_response(StatusCode::NOT_FOUND, body, "Cookie, Accept-Encoding", &[])
}

// ---------------------------------------------------------------------------------------------
// Sessions

struct SessionState {
    backend: Backend,
    sid: String,
    data: SessionMap,
    modified: bool,
}

impl SessionState {
    async fn open(
        headers: &HeaderMap,
        cfg: &FabLoginConfig,
        secret: &str,
        now: i64,
    ) -> Result<Self, String> {
        let backend = cfg
            .backend()
            .ok_or_else(|| "invalid session backend".to_string())?;
        let cookie = cookie_value(headers, &cfg.session_cookie_name);
        let mut data = SessionMap::default();
        if cfg.session_permanent {
            data.set_bool("_permanent", true);
        }
        match backend {
            Backend::Database => {
                let sid = session::random_session_id()?;
                if let Some(cookie) = cookie
                    && let Some(loaded_sid) = unsign_session_id(secret, &cookie)
                    && let Some(loaded) = session::db_load_session(&loaded_sid).await?
                {
                    return Ok(Self {
                        backend,
                        sid: loaded_sid,
                        data: loaded,
                        modified: false,
                    });
                }
                Ok(Self {
                    backend,
                    sid,
                    data,
                    modified: false,
                })
            }
            Backend::SecureCookie => {
                if let Some(cookie) = cookie
                    && let Ok(value) = load_cookie_session(
                        secret,
                        &cookie,
                        now,
                        Some(cfg.session_lifetime_seconds),
                    )
                    && let Some(loaded) = SessionMap::from_json(&value)
                {
                    data = loaded;
                }
                Ok(Self {
                    backend,
                    sid: String::new(),
                    data,
                    modified: false,
                })
            }
        }
    }

    fn logout_user_fields(&mut self) {
        self.data.remove("_user_id");
        self.data.remove("_fresh");
        self.data.remove("_id");
        self.modified = true;
    }

    fn clear(&mut self) {
        let permanent = self.data.get("_permanent").cloned();
        self.data = SessionMap::default();
        if let Some(value) = permanent {
            self.data.set("_permanent", value);
        }
        self.modified = true;
    }

    /// Flask-Login session protection + `[fab] session_max_lifetime_minutes` +
    /// `[fab] token_generation` invalidation. Returns the active user id and token generation.
    async fn refresh_auth(
        &mut self,
        cfg: &FabLoginConfig,
        headers: &HeaderMap,
        remote: &str,
        now_f: f64,
    ) -> Result<Option<(String, i64)>, String> {
        if self.data.has_content() {
            let ident = session::flask_login_id(remote, user_agent(headers));
            let same_ident = self.data.get_str("_id") == Some(ident.as_str());
            if !same_ident && !matches!(self.data.get("_fresh"), Some(&SessionValue::Bool(false))) {
                self.data.set_bool("_fresh", false);
                self.modified = true;
            }
        }
        let Some(user_id) = self.data.get_str("_user_id").map(str::to_string) else {
            return Ok(None);
        };
        let Some(generation) = airflow_fab::token_generation(&user_id).await? else {
            return Ok(None);
        };
        if cfg.session_max_lifetime_seconds > 0 {
            let max = cfg.session_max_lifetime_seconds as f64;
            if let Some(login_at) = self.data.get_f64("_login_at") {
                if now_f > login_at + max {
                    self.logout_user_fields();
                    self.data.remove("_login_at");
                    return Ok(None);
                }
            } else {
                self.data.set_f64("_login_at", now_f);
                self.modified = true;
            }
        }
        let session_generation = self.data.get_i64("_token_generation").unwrap_or(0);
        if session_generation != generation {
            self.logout_user_fields();
            return Ok(None);
        }
        Ok(Some((user_id, generation)))
    }

    fn token_ttl(&self, cfg: &FabLoginConfig, now_f: f64) -> i64 {
        let base = expiration(false);
        if cfg.session_max_lifetime_seconds <= 0 {
            return base;
        }
        let Some(login_at) = self.data.get_f64("_login_at") else {
            return base;
        };
        let remaining = login_at + cfg.session_max_lifetime_seconds as f64 - now_f;
        base.min(remaining as i64).max(1)
    }

    async fn commit(
        &self,
        response: &mut Response,
        cfg: &FabLoginConfig,
        secret: &str,
        now: i64,
    ) -> Result<(), String> {
        if !self.data.has_content() {
            if self.modified {
                if self.backend == Backend::Database && !self.sid.is_empty() {
                    session::db_delete_session(&self.sid).await?;
                }
                append_header(
                    response,
                    header::SET_COOKIE,
                    &format!(
                        "{}=; Expires=Thu, 01 Jan 1970 00:00:00 GMT; Max-Age=0; Path={}",
                        cfg.session_cookie_name, cfg.session_cookie_path
                    ),
                );
            }
            return Ok(());
        }
        if self.backend == Backend::Database && (self.modified || cfg.session_refresh_each_request)
        {
            session::db_save_session(&self.sid, &self.data, now + cfg.session_lifetime_seconds)
                .await?;
        }
        let permanent = matches!(self.data.get("_permanent"), Some(SessionValue::Bool(true)));
        if !(self.modified || (permanent && cfg.session_refresh_each_request)) {
            return Ok(());
        }
        let value = match self.backend {
            Backend::Database => sign_session_id(secret, &self.sid),
            Backend::SecureCookie => {
                let json =
                    serde_json::to_vec(&self.data.to_json()).map_err(|err| err.to_string())?;
                sign_cookie_session(secret, &json, now)
            }
        };
        let mut header = format!("{}={}", cfg.session_cookie_name, value);
        if permanent {
            header.push_str(&format!(
                "; Expires={}",
                cookie_expiry(now, cfg.session_lifetime_seconds)
            ));
        }
        if cfg.session_cookie_secure {
            header.push_str("; Secure");
        }
        if cfg.session_cookie_httponly {
            header.push_str("; HttpOnly");
        }
        header.push_str(&format!("; Path={}", cfg.session_cookie_path));
        if let Some(samesite) = cfg
            .session_cookie_samesite
            .as_deref()
            .filter(|value| !value.is_empty())
        {
            header.push_str(&format!("; SameSite={samesite}"));
        }
        append_header(response, header::SET_COOKIE, &header);
        Ok(())
    }
}

fn token_cookie(cfg: &FabLoginConfig, token: &str, request_https: bool) -> String {
    let root = root_path();
    let mut header = format!("_token={token}");
    if cfg.api_ssl_cert || request_https {
        header.push_str("; Secure");
    }
    header.push_str(&format!("; HttpOnly; Path={root}; SameSite=Lax"));
    header
}

fn delete_token_cookie(cfg: &FabLoginConfig, now: i64, request_https: bool) -> String {
    let root = root_path();
    let expires = chrono::DateTime::from_timestamp(now, 0)
        .unwrap_or_else(chrono::Utc::now)
        .format("%a, %d %b %Y %H:%M:%S GMT");
    let mut header =
        format!("_token=\"\"; expires={expires}; HttpOnly; Max-Age=0; Path={root}; SameSite=lax");
    if cfg.api_ssl_cert || request_https {
        header.push_str("; Secure");
    }
    header
}

fn secret_or_error() -> Option<String> {
    airflow_fab::secret_key()
}

fn login_url_with_next(cfg: &FabLoginConfig, next: &str) -> String {
    let mut serializer = form_urlencoded::Serializer::new(String::new());
    serializer.append_pair("next", next);
    format!("{}?{}", cfg.login_url, serializer.finish())
}

fn token_ttl_for(cfg: &FabLoginConfig, state: &SessionState, now_f: f64) -> i64 {
    state.token_ttl(cfg, now_f)
}

#[allow(clippy::too_many_arguments)]
async fn authenticated_redirect(
    cfg: &FabLoginConfig,
    state: &SessionState,
    secret: &str,
    req_headers: &HeaderMap,
    host_url: &str,
    next: Option<&str>,
    index_url: &str,
    user_id: &str,
    generation: i64,
    now: i64,
    head_only: bool,
    request_https: bool,
) -> Response {
    let next_url = fab_safe_url(next, host_url, index_url);
    let ttl = token_ttl_for(cfg, state, now_float());
    let token = match airflow_auth::login_token_with_ttl(user_id, generation, now, ttl) {
        Ok(token) => token,
        Err(err) => {
            return werkzeug_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Internal Server Error",
                &err.message(),
                true,
            );
        }
    };
    let mut response =
        redirect_response(StatusCode::FOUND, &next_url, true, req_headers, head_only);
    append_header(
        &mut response,
        header::SET_COOKIE,
        &token_cookie(cfg, &token, request_https),
    );
    if let Err(err) = state.commit(&mut response, cfg, secret, now).await {
        eprintln!("airflow: FAB session save failed: {err}");
        return werkzeug_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Internal Server Error",
            "Internal Server Error",
            true,
        );
    }
    response
}

// ---------------------------------------------------------------------------------------------
// Login

fn flash_block(flashes: &[(String, String)]) -> String {
    let mut block = String::from("\n\n  \n");
    for (category, message) in flashes {
        if category.eq_ignore_ascii_case("warning")
            && message.to_lowercase().contains("access is denied")
        {
            continue;
        }
        block.push_str(&format!(
            "    \n      \n      \n        <div class=\"alert alert-{}\"><button type=\"button\" class=\"close\" data-dismiss=\"alert\">&times;</button>{}</div>\n      \n    \n  \n",
            html_escape(category),
            html_escape(message)
        ));
    }
    block.push_str("\n  \n\n          \n\n");
    block
}

fn error_spans(error: Option<&str>) -> String {
    match error {
        Some(message) => format!(
            "\n                            <span class=\"help-inline\">[{}]</span><br>\n                            ",
            html_escape(message)
        ),
        None => String::new(),
    }
}

fn register_link(cfg: &FabLoginConfig) -> String {
    if !cfg.auth_user_registration {
        return String::new();
    }
    let root = root_path();
    format!(
        "\n                                <a href=\"{root}auth/registeruser\" class=\"btn btn-block btn-primary\" data-toggle=\"tooltip\" rel=\"tooltip\"\n                                title=\"If you are not already a user, please register\">\n                                    Register\n                                </a>"
    )
}

fn render_login_page(
    cfg: &FabLoginConfig,
    csrf_token: &str,
    flashes: &[(String, String)],
    username: &str,
    username_error: Option<&str>,
    password_error: Option<&str>,
) -> String {
    let values: [(&str, String); 10] = [
        ("{{csrf_token}}", html_escape(csrf_token)),
        ("{{navbar_color}}", html_escape(&cfg.navbar_color)),
        ("{{server_timezone}}", html_escape(&cfg.server_timezone)),
        ("{{hostname}}", html_escape(&cfg.hostname)),
        ("{{flash}}", flash_block(flashes)),
        (
            "{{username_error_class}}",
            if username_error.is_some() {
                " error".to_string()
            } else {
                String::new()
            },
        ),
        ("{{username_value}}", html_escape(username)),
        ("{{username_errors}}", error_spans(username_error)),
        ("{{password_errors}}", error_spans(password_error)),
        ("{{register_link}}", register_link(cfg)),
    ];
    let mut template = LOGIN_TEMPLATE;
    let mut rendered = String::with_capacity(template.len() + 256);
    while let Some(start) = template.find("{{") {
        rendered.push_str(&template[..start]);
        let rest = &template[start..];
        let Some(end) = rest.find("}}") else {
            rendered.push_str(rest);
            template = "";
            break;
        };
        let marker = &rest[..end + 2];
        if let Some((_, value)) = values.iter().find(|(name, _)| *name == marker) {
            rendered.push_str(value);
        } else {
            rendered.push_str(marker);
        }
        template = &rest[end + 2..];
    }
    rendered.push_str(template);
    let root = root_path();
    if root != "/" {
        rendered = rendered.replace("\"/auth/", &format!("\"{root}auth/"));
    }
    rendered
}

pub async fn handle_login(original: Original, req: Request) -> Response {
    if ::airflow_auth::simple::enabled() || sent_to_original("AIRFLOW_FAB") {
        return original::proxy(State(original), req).await;
    }
    let Some(cfg) = native_config().await else {
        return original::proxy(State(original), req).await;
    };
    if cfg.backend() == Some(Backend::Database) && airflow_db::pool().await.is_none() {
        return original::proxy(State(original), req).await;
    }
    if secret_or_error().is_none() {
        return original::proxy(State(original), req).await;
    }
    match *req.method() {
        Method::GET | Method::HEAD => {
            let head_only = *req.method() == Method::HEAD;
            login_get(original, req, &cfg, head_only).await
        }
        Method::POST => login_post(original, req, &cfg).await,
        Method::OPTIONS => empty_response(
            StatusCode::OK,
            &[
                (header::ALLOW, "POST, OPTIONS, GET, HEAD"),
                (header::VARY, "Cookie, Accept-Encoding"),
            ],
        ),
        _ => method_not_allowed("POST, OPTIONS, GET, HEAD"),
    }
}

async fn login_get(
    original: Original,
    req: Request,
    cfg: &FabLoginConfig,
    head_only: bool,
) -> Response {
    let Some(secret) = secret_or_error() else {
        return original::proxy(State(original), req).await;
    };
    let now = now_seconds();
    let effective = crate::proxy::effective(&req);
    let request_https = effective.scheme == "https";
    let host = request_host(&req);
    let host_url = request_host_url(host.as_deref(), &effective.scheme);
    let remote = effective.client;
    let next = query_value(req.uri().query().unwrap_or_default(), "next");
    let headers = req.headers().clone();
    let mut state = match SessionState::open(&headers, cfg, &secret, now).await {
        Ok(state) => state,
        Err(err) => {
            eprintln!("airflow: FAB session open failed: {err}");
            return werkzeug_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Internal Server Error",
                "Internal Server Error",
                true,
            );
        }
    };
    let auth = match state
        .refresh_auth(cfg, &headers, &remote, now_float())
        .await
    {
        Ok(auth) => auth,
        Err(err) => {
            eprintln!("airflow: FAB session user lookup failed: {err}");
            return werkzeug_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Internal Server Error",
                "Internal Server Error",
                true,
            );
        }
    };
    let index_url = format!("{}auth/", root_path());
    if let Some((user_id, generation)) = auth {
        return authenticated_redirect(
            cfg,
            &state,
            &secret,
            &headers,
            &host_url,
            next.as_deref(),
            &index_url,
            &user_id,
            generation,
            now,
            head_only,
            request_https,
        )
        .await;
    }
    if !state.data.contains(&cfg.csrf_field_name) {
        let nonce = match session::random_csrf_nonce() {
            Ok(nonce) => nonce,
            Err(err) => {
                eprintln!("airflow: FAB CSRF nonce failed: {err}");
                return werkzeug_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Internal Server Error",
                    "Internal Server Error",
                    true,
                );
            }
        };
        state.data.set_str(&cfg.csrf_field_name, nonce);
        state.modified = true;
    }
    if !state.data.contains("locale") {
        state
            .data
            .set_str("locale", cfg.babel_default_locale.clone());
        state.modified = true;
    }
    let nonce = state
        .data
        .get_str(&cfg.csrf_field_name)
        .unwrap_or_default()
        .to_string();
    let csrf = match session::csrf_token(&secret, &nonce, now) {
        Ok(token) => token,
        Err(err) => {
            eprintln!("airflow: FAB CSRF token failed: {err}");
            return werkzeug_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Internal Server Error",
                "Internal Server Error",
                true,
            );
        }
    };
    let flashes = state.data.take_flashes();
    if !flashes.is_empty() {
        state.modified = true;
    }
    let body = render_login_page(cfg, &csrf, &flashes, "", None, None);
    let mut response = html_response(StatusCode::OK, body, true, &headers, head_only);
    if let Err(err) = state.commit(&mut response, cfg, &secret, now).await {
        eprintln!("airflow: FAB session save failed: {err}");
        return werkzeug_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Internal Server Error",
            "Internal Server Error",
            true,
        );
    }
    response
}

/// Flask-WTF's `WTF_CSRF_SSL_STRICT` Referer check: an effective HTTPS POST must come from the
/// same origin as the request host.
fn referer_check(headers: &HeaderMap, host: Option<&str>) -> Result<(), &'static str> {
    let referer = headers
        .get(header::REFERER)
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty())
        .ok_or("The referrer header is missing.")?;
    let host = host
        .filter(|value| !value.is_empty())
        .unwrap_or("localhost");
    let good = format!("https://{host}/");
    if same_origin(referer, &good) {
        Ok(())
    } else {
        Err("The referrer does not match the host.")
    }
}

fn split_origin(uri: &str) -> Option<(String, Option<String>, Option<u16>)> {
    let (scheme, rest) = match uri.find(':') {
        Some(index)
            if index > 0
                && uri[..index]
                    .chars()
                    .next()
                    .is_some_and(|first| first.is_ascii_alphabetic())
                && uri[..index]
                    .chars()
                    .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '+' | '-' | '.')) =>
        {
            (uri[..index].to_ascii_lowercase(), &uri[index + 1..])
        }
        _ => (String::new(), uri),
    };
    let netloc = match rest.strip_prefix("//") {
        Some(after) => {
            let end = after.find(['/', '?', '#']).unwrap_or(after.len());
            &after[..end]
        }
        None => "",
    };
    let hostport = netloc
        .rsplit_once('@')
        .map_or(netloc, |(_, hostport)| hostport);
    let (hostname, port_text) = if let Some(after_bracket) = hostport.strip_prefix('[') {
        let end = after_bracket.find(']')?;
        let rest = &after_bracket[end + 1..];
        let port = if rest.is_empty() {
            None
        } else {
            Some(rest.strip_prefix(':')?)
        };
        (&after_bracket[..end], port)
    } else if let Some((host, port)) = hostport.rsplit_once(':') {
        (host, Some(port))
    } else {
        (hostport, None)
    };
    if hostname.is_empty() {
        return None;
    }
    let port = match port_text {
        Some(text) if !text.is_empty() => Some(text.parse::<u16>().ok()?),
        Some(_) => return None,
        None => None,
    };
    Some((scheme, Some(hostname.to_ascii_lowercase()), port))
}

fn same_origin(current_uri: &str, compare_uri: &str) -> bool {
    let Some(current) = split_origin(current_uri) else {
        return false;
    };
    let Some(compare) = split_origin(compare_uri) else {
        return false;
    };
    current == compare
}

/// Werkzeug's `MAX_FORM_PARTS`, as Flask sets it.
const MAX_FORM_PARTS: usize = 1_000;

struct FormData {
    fields: Vec<(String, String)>,
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    (!needle.is_empty())
        .then(|| {
            haystack
                .windows(needle.len())
                .position(|window| window == needle)
        })
        .flatten()
}

fn multipart_boundary(content_type: &str) -> Option<String> {
    let mut parts = content_type.split(';');
    if !parts
        .next()?
        .trim()
        .eq_ignore_ascii_case("multipart/form-data")
    {
        return None;
    }
    for parameter in parts {
        let Some((key, value)) = parameter.split_once('=') else {
            continue;
        };
        if !key.trim().eq_ignore_ascii_case("boundary") {
            continue;
        }
        let value = value.trim();
        let boundary = value
            .strip_prefix('"')
            .and_then(|rest| rest.strip_suffix('"'))
            .unwrap_or(value);
        return (!boundary.is_empty()).then(|| boundary.to_string());
    }
    None
}

fn disposition_param(value: &str, wanted: &str) -> Option<String> {
    for parameter in value.split(';').skip(1) {
        let Some((key, value)) = parameter.split_once('=') else {
            continue;
        };
        if !key.trim().eq_ignore_ascii_case(wanted) {
            continue;
        }
        let value = value.trim();
        if let Some(quoted) = value.strip_prefix('"') {
            let mut out = String::new();
            let mut chars = quoted.chars();
            while let Some(ch) = chars.next() {
                match ch {
                    '\\' => out.push(chars.next()?),
                    '"' => break,
                    other => out.push(other),
                }
            }
            return Some(out);
        }
        return Some(value.to_string());
    }
    None
}

impl FormData {
    fn is_multipart(headers: &HeaderMap) -> bool {
        headers
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value
                    .split(';')
                    .next()
                    .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("multipart/form-data"))
            })
    }

    fn parse_multipart(headers: &HeaderMap, body: &[u8]) -> Option<Self> {
        let content_type = headers
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())?;
        let boundary = multipart_boundary(content_type)?;
        // Every needle starts at a line break, which a boundary cannot contain: each search stays
        // linear and stops at the first hit, so the whole body is scanned once.
        let marker = format!("\n--{boundary}");
        let marker = marker.as_bytes();
        let first = if body.starts_with(&marker[1..]) {
            0
        } else {
            find_bytes(body, marker)? + 1
        };
        let mut position = first + marker.len() - 1;
        let mut fields = Vec::new();
        let mut parts = 0;
        loop {
            if body.get(position..position + 2) == Some(b"--") {
                break;
            }
            parts += 1;
            if parts > MAX_FORM_PARTS {
                return None;
            }
            if body.get(position..position + 2) == Some(b"\r\n") {
                position += 2;
            } else if body.get(position) == Some(&b'\n') {
                position += 1;
            } else {
                return None;
            }
            let rest = body.get(position..)?;
            let (offset, separator_len) = (0..rest.len()).find_map(|at| {
                if rest[at..].starts_with(b"\n\n") {
                    Some((at, 2))
                } else if rest[at..].starts_with(b"\r\n\r\n") {
                    Some((at, 4))
                } else {
                    None
                }
            })?;
            let header_end = position + offset;
            let header_text = String::from_utf8_lossy(&body[position..header_end]);
            let content_start = header_end + separator_len;
            let found = content_start + find_bytes(body.get(content_start..)?, marker)?;
            let next = if found > content_start && body[found - 1] == b'\r' {
                found - 1
            } else {
                found
            };
            let mut name = None;
            for line in header_text.split('\n') {
                let line = line.trim_end_matches('\r');
                let Some((header, value)) = line.split_once(':') else {
                    continue;
                };
                if header.trim().eq_ignore_ascii_case("content-disposition") {
                    name = disposition_param(value, "name");
                    break;
                }
            }
            if let Some(name) = name {
                fields.push((
                    name,
                    String::from_utf8_lossy(&body[content_start..next]).into_owned(),
                ));
            }
            position = found + marker.len();
        }
        Some(Self { fields })
    }

    fn parse(headers: &HeaderMap, body: &[u8]) -> Self {
        let is_form = headers
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value
                    .to_ascii_lowercase()
                    .starts_with("application/x-www-form-urlencoded")
            });
        if !is_form {
            return Self { fields: Vec::new() };
        }
        let mut fields = Vec::new();
        for (key, value) in form_urlencoded::parse(body) {
            fields.push((key.into_owned(), value.into_owned()));
        }
        Self { fields }
    }

    fn get(&self, name: &str) -> Option<&str> {
        self.fields
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }

    fn csrf_token(&self, cfg: &FabLoginConfig, headers: &HeaderMap) -> Option<String> {
        if let Some(value) = self.get(&cfg.csrf_field_name) {
            return Some(value.to_string());
        }
        for (key, value) in &self.fields {
            if key.ends_with(&cfg.csrf_field_name) && !value.is_empty() {
                return Some(value.clone());
            }
        }
        for header_name in &cfg.csrf_headers {
            let Ok(name) = HeaderName::from_bytes(header_name.to_ascii_lowercase().as_bytes())
            else {
                continue;
            };
            if let Some(value) = headers.get(name).and_then(|value| value.to_str().ok())
                && !value.is_empty()
            {
                return Some(value.to_string());
            }
        }
        None
    }
}

// ---------------------------------------------------------------------------------------------
// Rate limiting (Flask-Limiter's in-memory fixed-window counter)

#[derive(Debug)]
struct RateWindow {
    started: Instant,
    period_seconds: u64,
    count: u32,
}

#[derive(Debug)]
struct RateLimitState {
    windows: HashMap<String, RateWindow>,
    last_sweep: Instant,
}

const RATE_SWEEP_INTERVAL: Duration = Duration::from_secs(60);

impl RateLimitState {
    fn new() -> Self {
        Self {
            windows: HashMap::new(),
            last_sweep: Instant::now(),
        }
    }

    fn sweep(&mut self, now: Instant) {
        if now.duration_since(self.last_sweep) < RATE_SWEEP_INTERVAL {
            return;
        }
        self.windows.retain(|_, window| {
            now.duration_since(window.started) < Duration::from_secs(window.period_seconds)
        });
        self.last_sweep = now;
    }
}

fn rate_state() -> &'static Mutex<RateLimitState> {
    static STATE: OnceLock<Mutex<RateLimitState>> = OnceLock::new();
    STATE.get_or_init(|| Mutex::new(RateLimitState::new()))
}

fn rate_limit_breach(cfg: &FabLoginConfig, client: &str) -> Option<String> {
    if !cfg.rate_limited || cfg.rate_limits.is_empty() {
        return None;
    }
    let now = Instant::now();
    let mut state = rate_state().lock().ok()?;
    state.sweep(now);
    let mut breach = None;
    for limit in &cfg.rate_limits {
        let key = format!(
            "fab_login|{client}|{}|{}|{}",
            limit.amount, limit.period_seconds, limit.text
        );
        let window = state.windows.entry(key).or_insert_with(|| RateWindow {
            started: now,
            period_seconds: limit.period_seconds,
            count: 0,
        });
        if now.duration_since(window.started) >= Duration::from_secs(limit.period_seconds) {
            window.started = now;
            window.count = 0;
        }
        window.count = window.count.saturating_add(1);
        if window.count > limit.amount && breach.is_none() {
            breach = Some(limit.text.clone());
        }
    }
    breach
}

fn api_window_key(client: &str, limit: &RateLimit) -> String {
    format!(
        "fab_api_token|{client}|{}|{}|{}",
        limit.amount, limit.period_seconds, limit.text
    )
}

fn api_limited(limits: &[RateLimit], client: &str) -> bool {
    let Ok(mut state) = rate_state().lock() else {
        return false;
    };
    let now = Instant::now();
    state.sweep(now);
    limits.iter().any(|limit| {
        let key = api_window_key(client, limit);
        let Some(window) = state.windows.get_mut(&key) else {
            return false;
        };
        if now.duration_since(window.started) >= Duration::from_secs(limit.period_seconds) {
            window.started = now;
            window.count = 0;
            return false;
        }
        window.count >= limit.amount
    })
}

fn api_record_failure(limits: &[RateLimit], client: &str) {
    let Ok(mut state) = rate_state().lock() else {
        return;
    };
    let now = Instant::now();
    state.sweep(now);
    for limit in limits {
        let key = api_window_key(client, limit);
        let window = state.windows.entry(key).or_insert_with(|| RateWindow {
            started: now,
            period_seconds: limit.period_seconds,
            count: 0,
        });
        if now.duration_since(window.started) >= Duration::from_secs(limit.period_seconds) {
            window.started = now;
            window.count = 0;
        }
        window.count = window.count.saturating_add(1);
    }
}

/// `FabAirflowSecurityManagerOverride.is_api_login_allowed` for the FAB token login route.
pub(super) fn api_login_limited(cfg: &FabLoginConfig, client: &str) -> bool {
    cfg.rate_limited && !cfg.rate_limits.is_empty() && api_limited(&cfg.rate_limits, client)
}

/// `FabAirflowSecurityManagerOverride.count_failed_api_login` (only 401 answers are counted).
pub(super) fn count_failed_api_login(cfg: &FabLoginConfig, client: &str) {
    if cfg.rate_limited && !cfg.rate_limits.is_empty() {
        api_record_failure(&cfg.rate_limits, client);
    }
}

async fn login_post(original: Original, req: Request, cfg: &FabLoginConfig) -> Response {
    let Some(secret) = secret_or_error() else {
        return original::proxy(State(original), req).await;
    };
    let now = now_seconds();
    let effective = crate::proxy::effective(&req);
    let request_https = effective.scheme == "https";
    let host = request_host(&req);
    let host_url = request_host_url(host.as_deref(), &effective.scheme);
    let remote = effective.client;
    let next = query_value(req.uri().query().unwrap_or_default(), "next");
    let (parts, body) = req.into_parts();
    let headers = parts.headers.clone();
    let body = match axum::body::to_bytes(body, 16 << 20).await {
        Ok(bytes) => bytes,
        Err(_) => {
            return werkzeug_error(
                StatusCode::BAD_REQUEST,
                "Bad Request",
                "The browser (or proxy) sent a request that this server could not understand.",
                true,
            );
        }
    };
    let form = if FormData::is_multipart(&headers) {
        match FormData::parse_multipart(&headers, &body) {
            Some(form) => form,
            None => {
                let req = Request::from_parts(parts, axum::body::Body::from(body));
                return original::proxy(State(original), req).await;
            }
        }
    } else {
        FormData::parse(&headers, &body)
    };
    let mut state = match SessionState::open(&headers, cfg, &secret, now).await {
        Ok(state) => state,
        Err(err) => {
            eprintln!("airflow: FAB session open failed: {err}");
            return werkzeug_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Internal Server Error",
                "Internal Server Error",
                true,
            );
        }
    };
    if cfg.csrf_enabled && cfg.csrf_check_default {
        let token = form.csrf_token(cfg, &headers);
        let session_nonce = state.data.get_str(&cfg.csrf_field_name);
        if let Err(error) = session::validate_csrf(
            &secret,
            token.as_deref(),
            session_nonce,
            now,
            cfg.csrf_time_limit,
        ) {
            let mut response = csrf_error(error.message());
            let _ = state.commit(&mut response, cfg, &secret, now).await;
            return response;
        }
        if request_https
            && cfg.csrf_ssl_strict
            && let Err(reason) = referer_check(&headers, host.as_deref())
        {
            let mut response = csrf_error(reason);
            let _ = state.commit(&mut response, cfg, &secret, now).await;
            return response;
        }
    }
    if let Some(limited) = rate_limit_breach(cfg, &remote) {
        let mut response = werkzeug_error(
            StatusCode::TOO_MANY_REQUESTS,
            "Too Many Requests",
            &limited,
            true,
        );
        let _ = state.commit(&mut response, cfg, &secret, now).await;
        return response;
    }
    let auth = match state
        .refresh_auth(cfg, &headers, &remote, now_float())
        .await
    {
        Ok(auth) => auth,
        Err(err) => {
            eprintln!("airflow: FAB session user lookup failed: {err}");
            return werkzeug_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Internal Server Error",
                "Internal Server Error",
                true,
            );
        }
    };
    let index_url = format!("{}auth/", root_path());
    if let Some((user_id, generation)) = auth {
        return authenticated_redirect(
            cfg,
            &state,
            &secret,
            &headers,
            &host_url,
            next.as_deref(),
            &index_url,
            &user_id,
            generation,
            now,
            false,
            request_https,
        )
        .await;
    }
    let username = form.get("username").unwrap_or_default().to_string();
    let password = form.get("password").unwrap_or_default().to_string();
    let username_error = if username.trim().is_empty() {
        Some("This field is required.")
    } else {
        None
    };
    let password_error = if password.trim().is_empty() {
        Some("This field is required.")
    } else {
        None
    };
    if username_error.is_some() || password_error.is_some() {
        let nonce = state
            .data
            .get_str(&cfg.csrf_field_name)
            .unwrap_or_default()
            .to_string();
        let csrf = session::csrf_token(&secret, &nonce, now).unwrap_or_default();
        let flashes = state.data.take_flashes();
        if !flashes.is_empty() {
            state.modified = true;
        }
        let body = render_login_page(
            cfg,
            &csrf,
            &flashes,
            &username,
            username_error,
            password_error,
        );
        let mut response = html_response(StatusCode::OK, body, true, &headers, false);
        let _ = state.commit(&mut response, cfg, &secret, now).await;
        return response;
    }
    let next_url = fab_safe_url(next.as_deref(), &host_url, &index_url);
    let auth_result = match airflow_fab::authenticate(&username, &password).await {
        Ok(result) => result,
        Err(err) => {
            eprintln!("airflow: FAB login failed: {err}");
            return werkzeug_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Internal Server Error",
                "Internal Server Error",
                true,
            );
        }
    };
    let Some((user_id, generation)) = auth_result else {
        state
            .data
            .push_flash("warning", "Invalid login. Please try again.");
        state.modified = true;
        let location = login_url_with_next(cfg, &next_url);
        let mut response = redirect_response(StatusCode::FOUND, &location, true, &headers, false);
        if let Err(err) = state.commit(&mut response, cfg, &secret, now).await {
            eprintln!("airflow: FAB session save failed: {err}");
            return werkzeug_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Internal Server Error",
                "Internal Server Error",
                true,
            );
        }
        return response;
    };
    if state.backend == Backend::Database {
        state.sid = uuid::Uuid::new_v4().to_string();
    }
    let user_id_text = user_id.to_string();
    state.data.set_str("_user_id", &user_id_text);
    state.data.set_bool("_fresh", true);
    let ident = session::flask_login_id(&remote, user_agent(&headers));
    state.data.set_str("_id", ident);
    if cfg.session_max_lifetime_seconds > 0 {
        state.data.set_f64("_login_at", now_float());
    }
    state.data.set_i64("_token_generation", generation);
    state.modified = true;
    let ttl = token_ttl_for(cfg, &state, now_float());
    let token = match airflow_auth::login_token_with_ttl(&user_id_text, generation, now, ttl) {
        Ok(token) => token,
        Err(err) => {
            return werkzeug_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Internal Server Error",
                &err.message(),
                true,
            );
        }
    };
    let mut response = redirect_response(StatusCode::FOUND, &next_url, true, &headers, false);
    append_header(
        &mut response,
        header::SET_COOKIE,
        &token_cookie(cfg, &token, request_https),
    );
    if let Err(err) = state.commit(&mut response, cfg, &secret, now).await {
        eprintln!("airflow: FAB session save failed: {err}");
        return werkzeug_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Internal Server Error",
            "Internal Server Error",
            true,
        );
    }
    response
}

// ---------------------------------------------------------------------------------------------
// Logout, FAB index and slash redirects

pub async fn handle_login_no_slash(original: Original, req: Request) -> Response {
    if ::airflow_auth::simple::enabled() || sent_to_original("AIRFLOW_FAB") {
        return original::proxy(State(original), req).await;
    }
    let Some(_cfg) = native_config().await else {
        return original::proxy(State(original), req).await;
    };
    let effective = crate::proxy::effective(&req);
    let host = request_host(&req);
    let root = root_path();
    let mut location = format!(
        "{}://{}{}auth/login/",
        effective.scheme,
        host.as_deref().unwrap_or("localhost"),
        root
    );
    if let Some(query) = req.uri().query().filter(|query| !query.is_empty()) {
        location.push('?');
        location.push_str(query);
    }
    let headers = req.headers().clone();
    let head_only = *req.method() == Method::HEAD;
    redirect_response(
        StatusCode::PERMANENT_REDIRECT,
        &location,
        false,
        &headers,
        head_only,
    )
}

pub async fn handle_logout(original: Original, req: Request) -> Response {
    if ::airflow_auth::simple::enabled() || sent_to_original("AIRFLOW_FAB") {
        return original::proxy(State(original), req).await;
    }
    let Some(cfg) = native_config().await else {
        return original::proxy(State(original), req).await;
    };
    match *req.method() {
        Method::GET | Method::HEAD => {
            let location = format!("{}/", cfg.logout_url);
            let now = now_seconds();
            let request_https = crate::proxy::effective(&req).scheme == "https";
            Response::builder()
                .status(StatusCode::TEMPORARY_REDIRECT)
                .header(header::CONTENT_LENGTH, "0")
                .header(header::LOCATION, location)
                .header(
                    header::SET_COOKIE,
                    delete_token_cookie(&cfg, now, request_https),
                )
                .body(axum::body::Body::empty())
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        Method::OPTIONS => empty_response(StatusCode::OK, &[(header::ALLOW, "GET, OPTIONS, HEAD")]),
        _ => method_not_allowed("GET, OPTIONS, HEAD"),
    }
}

pub async fn handle_logout_slash(original: Original, req: Request) -> Response {
    if ::airflow_auth::simple::enabled() || sent_to_original("AIRFLOW_FAB") {
        return original::proxy(State(original), req).await;
    }
    let Some(cfg) = native_config().await else {
        return original::proxy(State(original), req).await;
    };
    if cfg.backend() == Some(Backend::Database) && airflow_db::pool().await.is_none() {
        return original::proxy(State(original), req).await;
    }
    match *req.method() {
        Method::GET | Method::HEAD => {
            let Some(secret) = secret_or_error() else {
                return original::proxy(State(original), req).await;
            };
            let now = now_seconds();
            let headers = req.headers().clone();
            let head_only = *req.method() == Method::HEAD;
            let mut state = match SessionState::open(&headers, &cfg, &secret, now).await {
                Ok(state) => state,
                Err(err) => {
                    eprintln!("airflow: FAB session open failed: {err}");
                    return werkzeug_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "Internal Server Error",
                        "Internal Server Error",
                        true,
                    );
                }
            };
            state.clear();
            let location = cfg
                .logout_redirect_url
                .clone()
                .unwrap_or_else(|| cfg.login_url.clone());
            let mut response =
                redirect_response(StatusCode::FOUND, &location, false, &headers, head_only);
            if let Err(err) = state.commit(&mut response, &cfg, &secret, now).await {
                eprintln!("airflow: FAB session delete failed: {err}");
                return werkzeug_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Internal Server Error",
                    "Internal Server Error",
                    true,
                );
            }
            response
        }
        Method::OPTIONS => empty_response(StatusCode::OK, &[(header::ALLOW, "GET, OPTIONS, HEAD")]),
        _ => method_not_allowed("GET, OPTIONS, HEAD"),
    }
}

pub async fn handle_index(original: Original, req: Request) -> Response {
    if ::airflow_auth::simple::enabled() || sent_to_original("AIRFLOW_FAB") {
        return original::proxy(State(original), req).await;
    }
    let Some(cfg) = native_config().await else {
        return original::proxy(State(original), req).await;
    };
    if cfg.backend() == Some(Backend::Database) && airflow_db::pool().await.is_none() {
        return original::proxy(State(original), req).await;
    }
    match *req.method() {
        Method::GET | Method::HEAD => {
            let Some(secret) = secret_or_error() else {
                return original::proxy(State(original), req).await;
            };
            let now = now_seconds();
            let effective = crate::proxy::effective(&req);
            let request_https = effective.scheme == "https";
            let remote = effective.client;
            let headers = req.headers().clone();
            let head_only = *req.method() == Method::HEAD;
            let mut state = match SessionState::open(&headers, &cfg, &secret, now).await {
                Ok(state) => state,
                Err(err) => {
                    eprintln!("airflow: FAB session open failed: {err}");
                    return werkzeug_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "Internal Server Error",
                        "Internal Server Error",
                        true,
                    );
                }
            };
            let auth = match state
                .refresh_auth(&cfg, &headers, &remote, now_float())
                .await
            {
                Ok(auth) => auth,
                Err(err) => {
                    eprintln!("airflow: FAB session user lookup failed: {err}");
                    return werkzeug_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "Internal Server Error",
                        "Internal Server Error",
                        true,
                    );
                }
            };
            let location = cfg.index_redirect.clone();
            let mut response =
                redirect_response(StatusCode::FOUND, &location, false, &headers, head_only);
            if let Some((user_id, generation)) = auth {
                let ttl = token_ttl_for(&cfg, &state, now_float());
                match airflow_auth::login_token_with_ttl(&user_id, generation, now, ttl) {
                    Ok(token) => {
                        append_header(
                            &mut response,
                            header::SET_COOKIE,
                            &token_cookie(&cfg, &token, request_https),
                        );
                    }
                    Err(err) => {
                        return werkzeug_error(
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "Internal Server Error",
                            &err.message(),
                            true,
                        );
                    }
                }
            }
            if let Err(err) = state.commit(&mut response, &cfg, &secret, now).await {
                eprintln!("airflow: FAB session save failed: {err}");
                return werkzeug_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Internal Server Error",
                    "Internal Server Error",
                    true,
                );
            }
            response
        }
        Method::OPTIONS => empty_response(StatusCode::OK, &[(header::ALLOW, "GET, OPTIONS, HEAD")]),
        _ => method_not_allowed("GET, OPTIONS, HEAD"),
    }
}

// ---------------------------------------------------------------------------------------------
// Static assets

fn valid_static_path(path: &str) -> bool {
    !path.is_empty()
        && !path.contains('\\')
        && !path.contains('\0')
        && path
            .split('/')
            .all(|segment| !segment.is_empty() && segment != "." && segment != "..")
}

fn lookup_asset(path: &str) -> Option<&'static EmbeddedAsset> {
    EMBEDDED_ASSETS
        .binary_search_by(|entry| entry.0.cmp(path))
        .ok()
        .map(|index| &EMBEDDED_ASSETS[index])
}

fn decompress_asset(bytes: &[u8]) -> Option<Vec<u8>> {
    let mut decoder = flate2::read::ZlibDecoder::new(bytes);
    let mut out = Vec::new();
    decoder.read_to_end(&mut out).ok()?;
    Some(out)
}

pub(super) fn http_date(timestamp: i64) -> String {
    chrono::DateTime::from_timestamp(timestamp, 0)
        .unwrap_or_else(chrono::Utc::now)
        .format("%a, %d %b %Y %H:%M:%S GMT")
        .to_string()
}

fn etag_matches(headers: &HeaderMap, etag: &str) -> bool {
    let Some(header) = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    header.trim() == "*"
        || header.split(',').any(|candidate| {
            let candidate = candidate.trim();
            candidate == etag
                || candidate
                    .strip_prefix("W/")
                    .is_some_and(|value| value == etag)
        })
}

pub(super) fn parse_http_date(value: &str) -> Option<i64> {
    chrono::NaiveDateTime::parse_from_str(value.trim(), "%a, %d %b %Y %H:%M:%S GMT")
        .ok()
        .map(|time| time.and_utc().timestamp())
}

fn static_headers(
    asset: &EmbeddedAsset,
    vary_accept: bool,
    extra: &[(HeaderName, String)],
) -> axum::http::response::Builder {
    let (path, _size, mtime, content_type, etag, _compressed) = *asset;
    let basename = path.rsplit('/').next().unwrap_or(path);
    let vary = if vary_accept {
        "Cookie, Accept-Encoding"
    } else {
        "Cookie"
    };
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(
            header::CONTENT_DISPOSITION,
            format!("inline; filename={basename}"),
        )
        .header(header::CONTENT_TYPE, content_type)
        .header(header::LAST_MODIFIED, http_date(mtime))
        .header(header::CACHE_CONTROL, "no-cache")
        .header(header::ETAG, etag)
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::VARY, vary);
    for (name, value) in extra {
        builder = builder.header(name.clone(), value.as_str());
    }
    builder
}

pub async fn handle_static(original: Original, req: Request) -> Response {
    if ::airflow_auth::simple::enabled() || sent_to_original("AIRFLOW_FAB") {
        return original::proxy(State(original), req).await;
    }
    let Some(_cfg) = native_config().await else {
        return original::proxy(State(original), req).await;
    };
    let method = req.method().clone();
    if !matches!(method, Method::GET | Method::HEAD | Method::OPTIONS) {
        return method_not_allowed("GET, OPTIONS, HEAD");
    }
    if method == Method::OPTIONS {
        return empty_response(StatusCode::OK, &[(header::ALLOW, "GET, OPTIONS, HEAD")]);
    }
    let head_only = method == Method::HEAD;
    let root = root_path();
    let raw = req
        .uri()
        .path()
        .strip_prefix("/auth/static/")
        .unwrap_or_default();
    let decoded = super::decode(raw);
    if !valid_static_path(&decoded) {
        let mut response = error_404(&root);
        if head_only {
            *response.body_mut() = axum::body::Body::empty();
        }
        return response;
    }
    let Some(asset) = lookup_asset(&decoded) else {
        let mut response = error_404(&root);
        if head_only {
            *response.body_mut() = axum::body::Body::empty();
        }
        return response;
    };
    let (_path, size, mtime, content_type, etag, compressed) = *asset;
    let vary_accept = !content_type_excluded(content_type);
    let headers = req.headers();
    if etag_matches(headers, etag) {
        let builder = Response::builder()
            .status(StatusCode::NOT_MODIFIED)
            .header(
                header::CONTENT_DISPOSITION,
                format!(
                    "inline; filename={}",
                    _path.rsplit('/').next().unwrap_or(_path)
                ),
            )
            .header(header::CACHE_CONTROL, "no-cache")
            .header(header::ETAG, etag)
            .header(header::ACCEPT_RANGES, "bytes")
            .header(
                header::VARY,
                if vary_accept {
                    "Cookie, Accept-Encoding"
                } else {
                    "Cookie"
                },
            );
        return builder
            .body(axum::body::Body::empty())
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }
    if !headers.contains_key(header::IF_NONE_MATCH)
        && let Some(since) = headers
            .get(header::IF_MODIFIED_SINCE)
            .and_then(|value| value.to_str().ok())
            .and_then(parse_http_date)
        && mtime <= since
    {
        return Response::builder()
            .status(StatusCode::NOT_MODIFIED)
            .header(
                header::CONTENT_DISPOSITION,
                format!(
                    "inline; filename={}",
                    _path.rsplit('/').next().unwrap_or(_path)
                ),
            )
            .header(header::CACHE_CONTROL, "no-cache")
            .header(header::ETAG, etag)
            .header(header::ACCEPT_RANGES, "bytes")
            .header(
                header::VARY,
                if vary_accept {
                    "Cookie, Accept-Encoding"
                } else {
                    "Cookie"
                },
            )
            .body(axum::body::Body::empty())
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }
    let Some(bytes) = decompress_asset(compressed) else {
        return werkzeug_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Internal Server Error",
            "Internal Server Error",
            true,
        );
    };
    if head_only {
        return static_headers(
            asset,
            vary_accept,
            &[(header::CONTENT_LENGTH, size.to_string())],
        )
        .body(axum::body::Body::empty())
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }
    if let Some(range) = headers
        .get(header::RANGE)
        .and_then(|value| value.to_str().ok())
        .filter(|value| value.starts_with("bytes="))
    {
        let value = &range["bytes=".len()..];
        if let Some((start, end)) = parse_range(value, size) {
            let slice = bytes[start..=end].to_vec();
            let headers = static_headers(
                asset,
                vary_accept,
                &[
                    (header::CONTENT_RANGE, format!("bytes {start}-{end}/{size}")),
                    (header::CONTENT_LENGTH, slice.len().to_string()),
                ],
            );
            return headers
                .status(StatusCode::PARTIAL_CONTENT)
                .body(axum::body::Body::from(slice))
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
        }
        let headers = static_headers(
            asset,
            vary_accept,
            &[
                (header::CONTENT_RANGE, format!("bytes */{size}")),
                (header::CONTENT_LENGTH, "0".to_string()),
            ],
        );
        return headers
            .status(StatusCode::RANGE_NOT_SATISFIABLE)
            .body(axum::body::Body::empty())
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    }
    let mut payload = bytes;
    let mut gzipped = false;
    if vary_accept
        && accepts_gzip(headers)
        && let Some(result) = gzip_bytes(&payload)
    {
        payload = result;
        gzipped = true;
    }
    let mut extra: Vec<(HeaderName, String)> = Vec::new();
    if gzipped {
        extra.push((header::CONTENT_ENCODING, "gzip".to_string()));
    }
    let content_length = payload.len();
    static_headers(asset, vary_accept, &extra)
        .header(header::CONTENT_LENGTH, content_length.to_string())
        .body(axum::body::Body::from(payload))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn parse_range(value: &str, size: usize) -> Option<(usize, usize)> {
    if size == 0 {
        return None;
    }
    let (start_text, end_text) = value.split_once('-')?;
    if start_text.is_empty() {
        let suffix: usize = end_text.parse().ok()?;
        if suffix == 0 {
            return None;
        }
        let start = size.saturating_sub(suffix);
        return Some((start, size - 1));
    }
    let start: usize = start_text.parse().ok()?;
    if start >= size {
        return None;
    }
    let end = if end_text.is_empty() {
        size - 1
    } else {
        end_text.parse::<usize>().ok()?.min(size - 1)
    };
    (start <= end).then_some((start, end))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn safe_next_matches_fab_get_safe_url() {
        let host = "http://localhost:8080/";
        let index = "/auth/";
        let cases = [
            ("", "/auth/"),
            ("/ui/", "http://localhost:8080/ui/"),
            ("https://localhost:8080/ui/", "https://localhost:8080/ui/"),
            ("http://localhost:8080/ui/", "http://localhost:8080/ui/"),
            ("HTTPS://localhost:8080/ui/", "https://localhost:8080/ui/"),
            ("//evil.example/", "/auth/"),
            ("///evil.example/", "http://localhost:8080/evil.example/"),
            ("/\\evil.example/", "http://localhost:8080/\\evil.example/"),
            ("\\\\evil.example", "http://localhost:8080/\\\\evil.example"),
            ("https://evil.example/", "/auth/"),
            ("https://localhost:8080%5C@evil.example/", "/auth/"),
            ("https://localhost:8080\\@evil.example/", "/auth/"),
            (
                "%2F%2Fevil.example",
                "http://localhost:8080/%2F%2Fevil.example",
            ),
            ("/ui/;x", "/auth/"),
            ("%2Fui%2F%3Bx", "/auth/"),
            ("/ui/%2e%2e/x", "http://localhost:8080/ui/%2e%2e/x"),
            ("javascript:alert(1)", "/auth/"),
            ("https:localhost:8080/ui", "/auth/"),
            ("\\ui/dags", "http://localhost:8080/\\ui/dags"),
            ("?next=/ui/", "http://localhost:8080/?next=/ui/"),
            ("#//evil", "http://localhost:8080/#//evil"),
            ("dags", "http://localhost:8080/dags"),
            ("..//evil", "http://localhost:8080/evil"),
            ("http:evil", "http://localhost:8080/evil"),
            ("https:///evil", "/auth/"),
            (" \\t/ui/", "http://localhost:8080/\\t/ui/"),
            ("http://localhost:8080", "http://localhost:8080"),
            ("http://localhost:8080?x=1", "http://localhost:8080?x=1"),
            ("a/./b", "http://localhost:8080/a/b"),
            ("a/../b", "http://localhost:8080/b"),
            ("../../etc/passwd", "http://localhost:8080/etc/passwd"),
        ];
        for (input, expected) in cases {
            assert_eq!(
                fab_safe_url(Some(input), host, index),
                expected,
                "next={input:?}"
            );
        }
        assert_eq!(fab_safe_url(None, host, index), index);
    }

    #[test]
    fn static_assets_embed_and_serve_the_reference_metadata() {
        let asset = lookup_asset("pin_32.png").expect("pin_32.png");
        assert_eq!(asset.1, 1201);
        assert_eq!(asset.3, "image/png");
        assert_eq!(asset.4, "\"1796989683.0-1201-1050812976\"");
        let bytes = decompress_asset(asset.5).expect("zlib");
        assert_eq!(bytes.len(), asset.1);
        let css = lookup_asset("appbuilder/css/bootstrap.min.css").expect("bootstrap");
        assert_eq!(css.3, "text/css; charset=utf-8");
        let font = lookup_asset("appbuilder/css/webfonts/fa-solid-900.woff2").expect("font");
        assert_eq!(font.3, "application/octet-stream");
        assert!(lookup_asset("nope").is_none());
        assert!(EMBEDDED_ASSETS.windows(2).all(|pair| pair[0].0 < pair[1].0));
    }

    #[test]
    fn static_paths_reject_traversal() {
        assert!(valid_static_path("dist/main.a6150ce6ec0f36ec794e.js"));
        for path in [
            "",
            "../secret",
            "a/../b",
            "a//b",
            "a\\b",
            "a\0b",
            "a/./b",
            "dist/",
        ] {
            assert!(!valid_static_path(path), "{path:?}");
        }
    }

    #[test]
    fn login_page_matches_the_reference_baseline() {
        let cfg = FabLoginConfig {
            supported: true,
            login_url: "/auth/login/".into(),
            logout_url: "/auth/logout".into(),
            index_redirect: "/".into(),
            app_theme: String::new(),
            auth_user_registration: false,
            babel_default_locale: "en".into(),
            logout_redirect_url: None,
            csrf_enabled: true,
            csrf_check_default: true,
            csrf_time_limit: Some(3600),
            csrf_field_name: "csrf_token".into(),
            csrf_headers: vec!["X-CSRFToken".into(), "X-CSRF-Token".into()],
            csrf_ssl_strict: true,
            session_backend: "database".into(),
            session_permanent: true,
            session_refresh_each_request: true,
            session_cookie_name: "session".into(),
            session_cookie_httponly: true,
            session_cookie_secure: false,
            session_cookie_samesite: Some("Lax".into()),
            session_cookie_path: "/".into(),
            session_lifetime_seconds: 2_592_000,
            session_max_lifetime_seconds: 0,
            rate_limited: true,
            rate_limits: vec![RateLimit {
                amount: 5,
                period_seconds: 40,
                text: "5 per 40 second".into(),
            }],
            navbar_color: "#fff".into(),
            server_timezone: "UTC".into(),
            hostname: "redact".into(),
            api_ssl_cert: false,
            auth_role_public: None,
            auth_user_registration_role: None,
            password_hash_method: "scrypt".into(),
        };
        let page = render_login_page(
            &cfg,
            "IjJlZTZjYzQ1Yzk0Njg5NWE4MTU1MDVlODgyMmI3NTFhMWI0NTgxNDQi.ayplYQ.w9qGfLSGKejmdkpO7WkqXo4f5i0",
            &[],
            "",
            None,
            None,
        );
        assert_eq!(page.len(), 16980);
        assert!(page.contains("id=\"loginbox\""));
        assert!(page.contains("name=\"csrf_token\""));
        let flash = render_login_page(
            &cfg,
            "ImNhOGI1NmRjYWQ2NDI5YzhhOTc2YjgwYjEzZWI3YmFlZjQzYjM5MmIi.ayplVQ.AoMccyuPeRDpi514ZUurdnUwoYI",
            &[("warning".into(), "Invalid login. Please try again.".into())],
            "",
            None,
            None,
        );
        assert_eq!(flash.len(), 17167);
        let error = render_login_page(
            &cfg,
            "IjRjOTA5OTBlOGEzZDU5MTc2MTg4YzMzMjlkM2ZlMzk1MTY2YjdjYjYi.ayplaQ.MXNgTZjqNoBzWqv2u-UJcDZxfQo",
            &[],
            "",
            Some("This field is required."),
            None,
        );
        assert_eq!(error.len(), 17106);
    }

    #[tokio::test]
    async fn secure_cookie_flags_follow_fab_config() {
        let cfg: FabLoginConfig = serde_json::from_value(serde_json::json!({
            "supported": true,
            "login_url": "/auth/login/",
            "logout_url": "/auth/logout",
            "index_redirect": "/",
            "app_theme": "",
            "auth_user_registration": false,
            "babel_default_locale": "en",
            "logout_redirect_url": null,
            "csrf_enabled": true,
            "csrf_check_default": true,
            "csrf_time_limit": 3600,
            "csrf_field_name": "csrf_token",
            "csrf_headers": ["X-CSRFToken"],
            "csrf_ssl_strict": true,
            "session_backend": "securecookie",
            "session_permanent": true,
            "session_refresh_each_request": true,
            "session_cookie_name": "session",
            "session_cookie_httponly": true,
            "session_cookie_secure": true,
            "session_cookie_samesite": "Lax",
            "session_cookie_path": "/airflow/",
            "session_lifetime_seconds": 2592000,
            "session_max_lifetime_seconds": 0,
            "rate_limited": false,
            "rate_limits": [],
            "navbar_color": "#fff",
            "server_timezone": "UTC",
            "hostname": "redact",
            "api_ssl_cert": true
        }))
        .expect("config");
        let mut state = SessionState {
            backend: Backend::SecureCookie,
            sid: String::new(),
            data: SessionMap::default(),
            modified: true,
        };
        state.data.set_bool("_permanent", true);
        state.data.set_str("csrf_token", "nonce");
        let mut response = StatusCode::OK.into_response();
        state
            .commit(&mut response, &cfg, "secret", 1_797_940_577)
            .await
            .expect("commit");
        let cookie = response
            .headers()
            .get(header::SET_COOKIE)
            .and_then(|value| value.to_str().ok())
            .expect("session cookie");
        assert!(cookie.starts_with("session="), "{cookie}");
        assert!(
            cookie.contains("; Secure; HttpOnly; Path=/airflow/; SameSite=Lax"),
            "{cookie}"
        );
        assert!(cookie.contains("; Expires=Thu, 21 Jan 2027"), "{cookie}");
        let token_cookie = token_cookie(&cfg, "jwt", false);
        assert_eq!(
            token_cookie,
            "_token=jwt; Secure; HttpOnly; Path=/; SameSite=Lax"
        );
        let deleted = delete_token_cookie(&cfg, 1_797_940_577, false);
        assert!(
            deleted.ends_with("; HttpOnly; Max-Age=0; Path=/; SameSite=lax; Secure"),
            "{deleted}"
        );
        let cleared = SessionState {
            backend: Backend::SecureCookie,
            sid: String::new(),
            data: SessionMap::default(),
            modified: true,
        };
        let mut response = StatusCode::OK.into_response();
        cleared
            .commit(&mut response, &cfg, "secret", 1_797_940_577)
            .await
            .expect("commit clear");
        let cookie = response
            .headers()
            .get(header::SET_COOKIE)
            .and_then(|value| value.to_str().ok())
            .expect("deleted session cookie");
        assert_eq!(
            cookie,
            "session=; Expires=Thu, 01 Jan 1970 00:00:00 GMT; Max-Age=0; Path=/airflow/"
        );
    }

    #[tokio::test]
    async fn redirect_and_error_bodies_match_werkzeug() {
        assert_eq!(redirect_body("/auth/login/").len(), 211);
        assert_eq!(redirect_body("/").len(), 189);
        assert_eq!(redirect_body("/auth/").len(), 199);
        let error = werkzeug_error(
            StatusCode::BAD_REQUEST,
            "Bad Request",
            "The CSRF token is missing.",
            true,
        );
        assert_eq!(error.status(), StatusCode::BAD_REQUEST);
        let body = axum::body::to_bytes(error.into_body(), 1024)
            .await
            .expect("error body");
        assert_eq!(
            String::from_utf8_lossy(&body),
            "<!doctype html>\n<html lang=en>\n<title>400 Bad Request</title>\n<h1>Bad Request</h1>\n<p>The CSRF token is missing.</p>\n"
        );
    }

    #[test]
    fn login_rate_limit_counts_posts_per_client() {
        let mut cfg = FabLoginConfig {
            supported: true,
            login_url: "/auth/login/".into(),
            logout_url: "/auth/logout".into(),
            index_redirect: "/".into(),
            app_theme: String::new(),
            auth_user_registration: false,
            babel_default_locale: "en".into(),
            logout_redirect_url: None,
            csrf_enabled: true,
            csrf_check_default: true,
            csrf_time_limit: Some(3600),
            csrf_field_name: "csrf_token".into(),
            csrf_headers: vec![],
            csrf_ssl_strict: true,
            session_backend: "database".into(),
            session_permanent: true,
            session_refresh_each_request: true,
            session_cookie_name: "session".into(),
            session_cookie_httponly: true,
            session_cookie_secure: false,
            session_cookie_samesite: Some("Lax".into()),
            session_cookie_path: "/".into(),
            session_lifetime_seconds: 2_592_000,
            session_max_lifetime_seconds: 0,
            rate_limited: false,
            rate_limits: vec![RateLimit {
                amount: 5,
                period_seconds: 40,
                text: "5 per 40 second".into(),
            }],
            navbar_color: "#fff".into(),
            server_timezone: "UTC".into(),
            hostname: "redact".into(),
            api_ssl_cert: false,
            auth_role_public: None,
            auth_user_registration_role: None,
            password_hash_method: "scrypt".into(),
        };
        assert!(rate_limit_breach(&cfg, "rate-limit-unit-test").is_none());
        cfg.rate_limited = true;
        for attempt in 1..=5 {
            assert!(
                rate_limit_breach(&cfg, "rate-limit-unit-test").is_none(),
                "attempt {attempt}"
            );
        }
        assert_eq!(
            rate_limit_breach(&cfg, "rate-limit-unit-test").as_deref(),
            Some("5 per 40 second")
        );
        assert_eq!(
            rate_limit_breach(&cfg, "rate-limit-unit-test").as_deref(),
            Some("5 per 40 second")
        );
        assert!(rate_limit_breach(&cfg, "rate-limit-unit-test-other").is_none());
        let limits = [RateLimit {
            amount: 5,
            period_seconds: 40,
            text: "5 per 40 second".into(),
        }];
        for _ in 0..4 {
            api_record_failure(&limits, "api-rate-limit-unit-test");
        }
        assert!(!api_limited(&limits, "api-rate-limit-unit-test"));
        api_record_failure(&limits, "api-rate-limit-unit-test");
        assert!(api_limited(&limits, "api-rate-limit-unit-test"));
        assert!(!api_limited(&limits, "api-rate-limit-unit-test-other"));
    }

    #[test]
    fn csrf_ssl_strict_compares_referer_origin() {
        assert!(same_origin(
            "https://example.com/auth/login/",
            "https://example.com/"
        ));
        assert!(same_origin(
            "https://EXAMPLE.com:8443/path",
            "https://example.com:8443/"
        ));
        assert!(!same_origin(
            "http://example.com/auth/login/",
            "https://example.com/"
        ));
        assert!(!same_origin(
            "https://evil.example/",
            "https://example.com/"
        ));
        assert!(!same_origin(
            "https://example.com:443/",
            "https://example.com/"
        ));
        let mut headers = HeaderMap::new();
        assert_eq!(
            referer_check(&headers, Some("example.com")),
            Err("The referrer header is missing.")
        );
        headers.insert(
            header::REFERER,
            "https://example.com/login".parse().unwrap(),
        );
        assert_eq!(referer_check(&headers, Some("example.com")), Ok(()));
        headers.insert(header::REFERER, "https://evil.example/".parse().unwrap());
        assert_eq!(
            referer_check(&headers, Some("example.com")),
            Err("The referrer does not match the host.")
        );
        headers.insert(header::REFERER, "".parse().unwrap());
        assert_eq!(
            referer_check(&headers, Some("example.com")),
            Err("The referrer header is missing.")
        );
    }

    #[test]
    fn multipart_form_fields_are_parsed() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            "multipart/form-data; boundary=abc123".parse().unwrap(),
        );
        let body = b"--abc123\r\nContent-Disposition: form-data; name=\"csrf_token\"\r\n\r\ntoken\r\n--abc123\r\nContent-Disposition: form-data; name=\"username\"\r\n\r\nairflow\r\n--abc123--\r\n";
        let form = FormData::parse_multipart(&headers, body).expect("multipart");
        assert_eq!(form.get("csrf_token"), Some("token"));
        assert_eq!(form.get("username"), Some("airflow"));
        assert!(FormData::parse_multipart(&headers, b"not multipart").is_none());
        let mut no_boundary = HeaderMap::new();
        no_boundary.insert(header::CONTENT_TYPE, "multipart/form-data".parse().unwrap());
        assert!(FormData::parse_multipart(&no_boundary, body).is_none());
    }

    #[test]
    fn multipart_parts_are_limited_and_take_the_first_line_break() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            "multipart/form-data; boundary=b".parse().unwrap(),
        );
        let part = "--b\nContent-Disposition: form-data; name=\"a\"\n\n1\n";
        let parse = |body: String| FormData::parse_multipart(&headers, body.as_bytes());
        let body = |parts| format!("{}--b--\n", part.repeat(parts));
        assert_eq!(parse(body(MAX_FORM_PARTS)).unwrap().fields.len(), 1_000);
        assert!(parse(body(MAX_FORM_PARTS + 1)).is_none());
        // A later CRLF does not move the end of an earlier LF part.
        let mixed = format!("preamble\n{part}{}", "--b\r\nX: y\r\n\r\nx\r\n--b--\r\n");
        assert_eq!(parse(mixed).unwrap().get("a"), Some("1"));
    }

    #[test]
    fn rate_limit_sweep_drops_only_expired_windows() {
        let now = Instant::now();
        let mut state = RateLimitState {
            windows: HashMap::from([
                (
                    "expired".to_string(),
                    RateWindow {
                        started: now - Duration::from_secs(120),
                        period_seconds: 40,
                        count: 1,
                    },
                ),
                (
                    "live".to_string(),
                    RateWindow {
                        started: now - Duration::from_secs(10),
                        period_seconds: 40,
                        count: 1,
                    },
                ),
            ]),
            last_sweep: now - RATE_SWEEP_INTERVAL,
        };
        state.sweep(now);
        assert!(!state.windows.contains_key("expired"));
        assert!(state.windows.contains_key("live"));
        let before = state.last_sweep;
        state.sweep(now);
        assert_eq!(state.last_sweep, before);
    }

    #[test]
    fn range_parsing_is_bounded() {
        assert_eq!(parse_range("0-5", 10), Some((0, 5)));
        assert_eq!(parse_range("5-", 10), Some((5, 9)));
        assert_eq!(parse_range("-3", 10), Some((7, 9)));
        assert_eq!(parse_range("10-", 10), None);
        assert_eq!(parse_range("-0", 10), None);
        assert_eq!(parse_range("4-2", 10), None);
    }
}
